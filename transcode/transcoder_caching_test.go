package transcode

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.senan.xyz/gonic/cache"
)

var gsb75665SharedProfile = NewProfile(CodecMP3, 0, "true")

type gsb75665ChunkTranscoder struct {
	chunks int
	size   int
	delay  time.Duration
	calls  atomic.Int64
}

func (t *gsb75665ChunkTranscoder) Transcode(ctx context.Context, _ Profile, _ string, out io.Writer) error {
	t.calls.Add(1)
	buf := make([]byte, t.size)
	for i := range buf {
		buf[i] = byte('a' + i%26)
	}
	for range t.chunks {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		if _, err := out.Write(buf); err != nil {
			return err
		}
		time.Sleep(t.delay)
	}
	return nil
}

type gsb75665SignalWriter struct {
	mu    sync.Mutex
	buf   bytes.Buffer
	first chan struct{}
	once  sync.Once
}

func (w *gsb75665SignalWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	n, err := w.buf.Write(p)
	w.once.Do(func() { close(w.first) })
	return n, err
}

func (w *gsb75665SignalWriter) Bytes() []byte {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Bytes()
}

func TestGSB75665CachingTranscoderSharesAndLateJoinerStartsAtBeginning(t *testing.T) {
	dir := t.TempDir()
	in := filepath.Join(dir, "source.bin")
	require.NoError(t, os.WriteFile(in, []byte("source"), 0o600))

	tr := &gsb75665ChunkTranscoder{chunks: 20, size: 256, delay: 15 * time.Millisecond}
	ct := NewCachingTranscoderWithConcurrency(tr, cache.New(t.TempDir(), 0), 1)

	firstCtx, cancelFirst := context.WithCancel(context.Background())
	first := &gsb75665SignalWriter{first: make(chan struct{})}
	firstDone := make(chan error, 1)
	go func() {
		firstDone <- ct.Transcode(firstCtx, gsb75665SharedProfile, in, first)
	}()

	select {
	case <-first.first:
	case <-time.After(time.Second):
		t.Fatal("first caller did not receive a beginning")
	}

	second := &gsb75665SignalWriter{first: make(chan struct{})}
	secondDone := make(chan error, 1)
	go func() {
		secondDone <- ct.Transcode(context.Background(), gsb75665SharedProfile, in, second)
	}()

	select {
	case <-second.first:
	case <-time.After(time.Second):
		t.Fatal("late caller did not receive a beginning within one second")
	}

	// The first caller stops. The shared job must keep running for the second.
	cancelFirst()
	require.ErrorIs(t, <-firstDone, context.Canceled)
	require.NoError(t, <-secondDone)

	wantLen := tr.chunks * tr.size
	require.Len(t, second.Bytes(), wantLen)
	// Both callers started at byte zero, not at the first caller's offset.
	require.Equal(t, second.Bytes()[:tr.size], first.Bytes()[:tr.size])
	require.Equal(t, int64(1), tr.calls.Load())
}

func TestGSB75665CachingTranscoderStopsAfterLastCaller(t *testing.T) {
	dir := t.TempDir()
	in := filepath.Join(dir, "source.bin")
	require.NoError(t, os.WriteFile(in, []byte("source"), 0o600))

	tr := &gsb75665ChunkTranscoder{chunks: 200, size: 256, delay: 10 * time.Millisecond}
	ct := NewCachingTranscoderWithConcurrency(tr, cache.New(t.TempDir(), 0), 1)

	ctx, cancel := context.WithCancel(context.Background())
	out := &gsb75665SignalWriter{first: make(chan struct{})}
	done := make(chan error, 1)
	go func() {
		done <- ct.Transcode(ctx, gsb75665SharedProfile, in, out)
	}()

	select {
	case <-out.first:
	case <-time.After(time.Second):
		t.Fatal("caller did not receive a beginning")
	}

	start := time.Now()
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
	require.Less(t, time.Since(start), time.Second, "job did not stop promptly")
}

func TestGSB75665CachingTranscoderRepeatPlaybackKeepsCompleteEnding(t *testing.T) {
	dir := t.TempDir()
	in := filepath.Join(dir, "source.bin")
	require.NoError(t, os.WriteFile(in, []byte("source"), 0o600))

	tr := &gsb75665ChunkTranscoder{chunks: 12, size: 128}
	ct := NewCachingTranscoderWithConcurrency(tr, cache.New(t.TempDir(), 0), 1)

	var first bytes.Buffer
	require.NoError(t, ct.Transcode(context.Background(), gsb75665SharedProfile, in, &first))
	require.Len(t, first.Bytes(), tr.chunks*tr.size)

	var second bytes.Buffer
	require.NoError(t, ct.Transcode(context.Background(), gsb75665SharedProfile, in, &second))
	require.Equal(t, first.Bytes(), second.Bytes())
	require.Equal(t, int64(1), tr.calls.Load())
}

func TestGSB75665CachingTranscoderWorksWithCustomTranscoderWithoutFFmpeg(t *testing.T) {
	dir := t.TempDir()
	in := filepath.Join(dir, "source.bin")
	require.NoError(t, os.WriteFile(in, []byte("source"), 0o600))

	tr := &gsb75665ChunkTranscoder{chunks: 4, size: 16}
	ct := NewCachingTranscoderWithConcurrency(tr, cache.New(t.TempDir(), 0), 1)

	var out bytes.Buffer
	require.NoError(t, ct.Transcode(context.Background(), PCM16le, in, &out))
	require.Len(t, out.Bytes(), 4*16)
}

func TestGSB75665PCMDefaultProfileEmitsWAVContainer(t *testing.T) {
	profile := DefaultProfiles[CodecPCM.Name]
	require.Equal(t, "wav", profile.Codec().Container)
	require.Equal(t, "wav", profile.Suffix())

	name, args, err := renderProfile(profile, "input.flac")
	require.NoError(t, err)
	require.NotEmpty(t, name)
	require.Contains(t, args, "wav")
	require.Contains(t, args, "pcm_s16le")
}

type gsb75665ContentTranscoder struct {
	calls atomic.Int64
}

func (t *gsb75665ContentTranscoder) Transcode(_ context.Context, _ Profile, in string, out io.Writer) error {
	t.calls.Add(1)
	b, err := os.ReadFile(in)
	if err != nil {
		return err
	}
	_, err = out.Write(b)
	return err
}

func TestGSB75665CachingTranscoderReplacedSourceGetsNewContent(t *testing.T) {
	dir := t.TempDir()
	in := filepath.Join(dir, "source.bin")
	require.NoError(t, os.WriteFile(in, []byte("first draft"), 0o600))

	tr := &gsb75665ContentTranscoder{}
	ct := NewCachingTranscoderWithConcurrency(tr, cache.New(t.TempDir(), 0), 1)

	var first bytes.Buffer
	require.NoError(t, ct.Transcode(context.Background(), gsb75665SharedProfile, in, &first))
	require.Equal(t, "first draft", first.String())

	require.NoError(t, os.WriteFile(in, []byte("second draft"), 0o600))

	var second bytes.Buffer
	require.NoError(t, ct.Transcode(context.Background(), gsb75665SharedProfile, in, &second))
	require.Equal(t, "second draft", second.String())
	require.Equal(t, int64(2), tr.calls.Load())
}

func TestGSB75665CachingTranscoderInFlightJobKeepsItsSnapshot(t *testing.T) {
	dir := t.TempDir()
	in := filepath.Join(dir, "source.bin")
	require.NoError(t, os.WriteFile(in, []byte("old"), 0o600))

	hold := make(chan struct{})
	tr := &gsb75665ContentTranscoder{}
	blocking := &gsb75665BlockingTranscoder{inner: tr, started: make(chan struct{}), hold: hold}
	ct := NewCachingTranscoderWithConcurrency(blocking, cache.New(t.TempDir(), 0), 1)

	var got bytes.Buffer
	done := make(chan error, 1)
	go func() {
		done <- ct.Transcode(context.Background(), gsb75665SharedProfile, in, &got)
	}()

	<-blocking.started
	require.NoError(t, os.WriteFile(in, []byte("new"), 0o600))
	close(hold)
	require.NoError(t, <-done)
	require.Equal(t, "old", got.String())
}

func TestGSB75665FFmpegTranscoderReportsRealFailureAndOnlyCancellationAsKilled(t *testing.T) {
	tr := NewFFmpegTranscoder()

	exitOne := NewProfile(CodecMP3, 0, `false`)
	err := tr.Transcode(context.Background(), exitOne, "input", io.Discard)
	require.ErrorIs(t, err, ErrFFmpegExit)
	require.NotErrorIs(t, err, ErrFFmpegKilled)

	ctx, cancel := context.WithCancel(context.Background())
	blocking := NewProfile(CodecMP3, 0, `sleep 10`)
	done := make(chan error, 1)
	go func() {
		done <- tr.Transcode(ctx, blocking, "input", io.Discard)
	}()
	time.Sleep(20 * time.Millisecond)
	cancel()
	err = <-done
	require.ErrorIs(t, err, ErrFFmpegKilled)
	require.ErrorIs(t, err, context.Canceled)
}

type gsb75665BlockingTranscoder struct {
	inner   Transcoder
	started chan struct{}
	hold    chan struct{}
}

func (t *gsb75665BlockingTranscoder) Transcode(ctx context.Context, profile Profile, in string, out io.Writer) error {
	close(t.started)
	select {
	case <-t.hold:
	case <-ctx.Done():
		return ctx.Err()
	}
	return t.inner.Transcode(ctx, profile, in, out)
}
