package transcode

import (
	"context"
	"crypto/md5"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"time"

	"go.senan.xyz/gonic/cache"
)

const perm = 0o644

const (
	readBufferSize  = 32 * 1024
	waitPollPeriod  = 10 * time.Millisecond
	identitySamples = 64 * 1024

	// The local audio pipeline is deliberately small. A single shared job per
	// key means several players of the same track only use one lane.
	defaultMaxConcurrentTranscodes = 2
)

// CachingTranscoder turns each distinct transcode into a single shared job.
// The job writes to a file-backed spool, and every caller follows that spool
// from the beginning. This means a late caller gets the already-generated
// beginning immediately, while the job keeps running until its last caller
// goes away. Completed output is renamed into place and remains available via
// CachedPath for later, repeated playback.
type CachingTranscoder struct {
	transcoder Transcoder
	cache      *cache.DirCache

	sem chan struct{}

	jobsMu sync.Mutex
	jobs   map[string]*cacheJob

	// Kept for callers that build a CachingTranscoder directly. The shared job
	// registry above is the source of truth for in-flight transcodes.
	locks keyedMutex
}

var _ Transcoder = (*CachingTranscoder)(nil)

func NewCachingTranscoder(t Transcoder, c *cache.DirCache) *CachingTranscoder {
	return NewCachingTranscoderWithConcurrency(t, c, defaultMaxConcurrentTranscodes)
}

// NewCachingTranscoderWithConcurrency is like NewCachingTranscoder, but lets
// the caller choose how many real transcodes may run at once. Callers beyond
// that limit attach to the same keyed job when possible, or wait for a slot.
func NewCachingTranscoderWithConcurrency(t Transcoder, c *cache.DirCache, maxConcurrent int) *CachingTranscoder {
	if maxConcurrent < 1 {
		maxConcurrent = 1
	}
	return &CachingTranscoder{
		transcoder: t,
		cache:      c,
		sem:        make(chan struct{}, maxConcurrent),
		jobs:       make(map[string]*cacheJob),
		locks:      keyedMutex{},
	}
}

func (t *CachingTranscoder) Transcode(ctx context.Context, profile Profile, in string, out io.Writer) error {
	t.cache.RLock()
	defer t.cache.RUnlock()

	if err := os.MkdirAll(t.cache.Path(), perm^0o111); err != nil {
		return fmt.Errorf("make cache path: %w", err)
	}

	// partial transcodes are not cacheable, and a seek changes the stream
	// content enough that it isn't useful to share it by cache key
	if profile.Seek() > 0 {
		// Even an uncached seek should read one stable source snapshot, so a
		// replacement halfway through can't splice two drafts together.
		snapshot, err := t.snapshot(ctx, in)
		if err != nil {
			return err
		}
		defer os.Remove(snapshot)
		return t.transcoder.Transcode(ctx, profile, snapshot, out)
	}

	key, err := keyFor(profile, in)
	if err != nil {
		return err
	}

	t.jobsMu.Lock()
	if job := t.jobs[key]; job != nil {
		job.readers++
		t.jobsMu.Unlock()
		return t.readJob(ctx, job, out)
	}

	path := filepath.Join(t.cache.Path(), key)
	info, statErr := os.Stat(path)
	switch {
	case statErr == nil && info.Size() > 0:
		t.jobsMu.Unlock()
		return copyCacheFile(path, out)
	case statErr != nil && !os.IsNotExist(statErr):
		t.jobsMu.Unlock()
		return fmt.Errorf("stat cache file: %w", statErr)
	}

	job, err := newCacheJob(t.cache.Path(), key, path)
	if err != nil {
		t.jobsMu.Unlock()
		return err
	}
	job.readers = 1
	t.jobs[key] = job
	t.jobsMu.Unlock()

	go t.runJob(profile, in, job)
	return t.readJob(ctx, job, out)
}

func (t *CachingTranscoder) CachedPath(profile Profile, in string) (string, func(), error) {
	if profile.Seek() > 0 {
		return "", nil, nil
	}

	key, err := keyFor(profile, in)
	if err != nil {
		return "", nil, err
	}

	t.cache.RLock()
	cleanup := func() {
		t.cache.RUnlock()
	}

	found := false
	defer func() {
		if !found {
			cleanup()
		}
	}()

	path := filepath.Join(t.cache.Path(), key)

	info, err := os.Stat(path)
	switch {
	case os.IsNotExist(err), err == nil && info.Size() == 0:
		return "", nil, nil
	case err != nil:
		return "", nil, fmt.Errorf("stat cache file: %w", err)
	}

	_ = os.Chtimes(path, time.Now(), time.Now()) // Touch for LRU cache purposes

	found = true
	return path, cleanup, nil
}

type cacheJob struct {
	key       string
	finalPath string
	tmpPath   string

	ctx    context.Context
	cancel context.CancelFunc

	mu     sync.Mutex
	size   int64
	done   bool
	err    error
	notify chan struct{}

	// guarded by CachingTranscoder.jobsMu
	readers int
}

func newCacheJob(dir, key, finalPath string) (*cacheJob, error) {
	f, err := os.CreateTemp(dir, key+".part-*")
	if err != nil {
		return nil, fmt.Errorf("create transcode spool: %w", err)
	}
	tmpPath := f.Name()
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return nil, fmt.Errorf("close transcode spool: %w", err)
	}
	_ = os.Chmod(tmpPath, perm)

	ctx, cancel := context.WithCancel(context.Background())
	return &cacheJob{
		key:       key,
		finalPath: finalPath,
		tmpPath:   tmpPath,
		ctx:       ctx,
		cancel:    cancel,
		notify:    make(chan struct{}),
	}, nil
}

func (j *cacheJob) addBytes(n int) {
	if n <= 0 {
		return
	}
	j.mu.Lock()
	j.size += int64(n)
	close(j.notify)
	j.notify = make(chan struct{})
	j.mu.Unlock()
}

func (j *cacheJob) finish(err error) {
	j.mu.Lock()
	j.err = err
	j.done = true
	close(j.notify)
	j.notify = make(chan struct{})
	j.mu.Unlock()
}

func (j *cacheJob) state() (notify chan struct{}, size int64, done bool, err error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.notify, j.size, j.done, j.err
}

func (j *cacheJob) isDone() (bool, error) {
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.done, j.err
}

func (t *CachingTranscoder) runJob(profile Profile, in string, job *cacheJob) {
	defer func() {
		t.jobsMu.Lock()
		if job.readers <= 0 && t.jobs[job.key] == job {
			delete(t.jobs, job.key)
		}
		t.jobsMu.Unlock()
	}()

	select {
	case t.sem <- struct{}{}:
		defer func() { <-t.sem }()
	case <-job.ctx.Done():
		job.finish(context.Canceled)
		_ = os.Remove(job.tmpPath)
		return
	}

	snapshot, err := t.snapshot(job.ctx, in)
	if err != nil {
		job.finish(err)
		_ = os.Remove(job.tmpPath)
		return
	}
	defer os.Remove(snapshot)

	f, err := os.OpenFile(job.tmpPath, os.O_WRONLY|os.O_TRUNC, perm)
	if err != nil {
		job.finish(fmt.Errorf("open transcode spool: %w", err))
		_ = os.Remove(job.tmpPath)
		return
	}

	jw := &jobWriter{w: f, job: job}
	err = t.transcoder.Transcode(job.ctx, profile, snapshot, jw)
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err == nil {
		if renameErr := os.Rename(job.tmpPath, job.finalPath); renameErr != nil {
			err = fmt.Errorf("commit transcode cache: %w", renameErr)
		}
	}
	if err != nil {
		_ = os.Remove(job.tmpPath)
	}
	job.finish(err)
}

func (t *CachingTranscoder) readJob(ctx context.Context, job *cacheJob, out io.Writer) error {
	defer t.detach(job)

	f, err := openJobFile(ctx, job)
	if err != nil {
		return err
	}
	defer f.Close()

	flush, _ := out.(interface{ Flush() })
	buf := make([]byte, readBufferSize)
	var offset int64

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		n, readErr := f.ReadAt(buf, offset)
		if n > 0 {
			written, writeErr := out.Write(buf[:n])
			offset += int64(written)
			if writeErr != nil {
				return writeErr
			}
			if written < n {
				return io.ErrShortWrite
			}
			if flush != nil {
				flush.Flush()
			}
			continue
		}
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return readErr
		}

		notify, size, done, jobErr := job.state()
		if done && offset >= size {
			return jobErr
		}
		if size > offset {
			continue // the writer appended between our read and state check
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-notify:
		case <-time.After(waitPollPeriod):
		}
	}
}

func openJobFile(ctx context.Context, job *cacheJob) (*os.File, error) {
	for {
		if f, err := os.Open(job.tmpPath); err == nil {
			return f, nil
		}
		if f, err := os.Open(job.finalPath); err == nil {
			return f, nil
		}
		if done, err := job.isDone(); done {
			if err != nil {
				return nil, err
			}
			return nil, os.ErrNotExist
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(waitPollPeriod):
		}
	}
}

func (t *CachingTranscoder) detach(job *cacheJob) {
	t.jobsMu.Lock()
	job.readers--
	last := job.readers <= 0
	if last && t.jobs[job.key] == job {
		delete(t.jobs, job.key)
	}
	t.jobsMu.Unlock()

	if last {
		// No one is waiting for bytes any more. Stop the encoder promptly;
		// another caller that arrives later gets a fresh job.
		job.cancel()
	}
}

func (t *CachingTranscoder) snapshot(ctx context.Context, in string) (string, error) {
	src, err := os.Open(in)
	if err != nil {
		return "", fmt.Errorf("open input: %w", err)
	}
	defer src.Close()

	dst, err := os.CreateTemp(t.cache.Path(), ".source-*")
	if err != nil {
		return "", fmt.Errorf("create source snapshot: %w", err)
	}
	dstPath := dst.Name()
	_ = os.Chmod(dstPath, perm)

	_, copyErr := io.CopyBuffer(dst, ctxReader{ctx: ctx, r: src}, make([]byte, 64*1024))
	closeErr := dst.Close()
	if copyErr == nil {
		copyErr = closeErr
	}
	if copyErr != nil {
		_ = os.Remove(dstPath)
		return "", fmt.Errorf("snapshot input: %w", copyErr)
	}
	return dstPath, nil
}

type ctxReader struct {
	ctx context.Context
	r   io.Reader
}

func (r ctxReader) Read(p []byte) (int, error) {
	select {
	case <-r.ctx.Done():
		return 0, r.ctx.Err()
	default:
		return r.r.Read(p)
	}
}

type jobWriter struct {
	w   io.Writer
	job *cacheJob
}

func (w *jobWriter) Write(p []byte) (int, error) {
	n, err := w.w.Write(p)
	w.job.addBytes(n)
	return n, err
}

func copyCacheFile(path string, out io.Writer) error {
	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("open cache file: %w", err)
	}
	defer f.Close()
	if _, err := io.Copy(out, f); err != nil {
		return fmt.Errorf("copy cache file: %w", err)
	}
	_ = os.Chtimes(path, time.Now(), time.Now()) // Touch for LRU cache purposes
	return nil
}

func keyFor(profile Profile, in string) (string, error) {
	name, args, err := renderProfile(profile, in)
	if err != nil {
		return "", fmt.Errorf("split command: %w", err)
	}
	if path, err := exec.LookPath(name); err == nil {
		name = path
	}

	identity, err := fileIdentity(in)
	if err != nil {
		return "", fmt.Errorf("identify input: %w", err)
	}
	args = append(args, identity)
	return cacheKey(name, args), nil
}

// fileIdentity makes the cache key follow the source content, not just its
// path. A replaced file therefore gets a new key, while an in-flight job keeps
// reading its own source snapshot. Size and mtime catch the normal cases
// cheaply; sampling the head and tail also catches same-sized replacements
// whose timestamp was preserved.
func fileIdentity(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return "", err
	}

	sum := md5.New()
	_, _ = fmt.Fprintf(sum, "%d:%d:", info.Size(), info.ModTime().UnixNano())

	sampleSize := min(int64(identitySamples), info.Size())
	if sampleSize > 0 {
		buf := make([]byte, sampleSize)
		offsets := []int64{0, info.Size() / 4, info.Size() / 2, info.Size() * 3 / 4, info.Size() - sampleSize}
		for _, offset := range offsets {
			offset = max(offset, 0)
			if n, err := f.ReadAt(buf, offset); err == nil || errors.Is(err, io.EOF) {
				_, _ = sum.Write(buf[:n])
			}
		}
	}

	return fmt.Sprintf("%x", sum.Sum(nil)), nil
}

func cacheKey(cmd string, args []string) string {
	// the cache is invalid whenever transcode command (which includes the
	// absolute filepath, bit rate args, replay gain args, etc.) changes
	sum := md5.New()
	_, _ = io.WriteString(sum, cmd)
	for _, arg := range args {
		_, _ = io.WriteString(sum, arg)
	}
	return fmt.Sprintf("%x", sum.Sum(nil))
}

type keyedMutex struct {
	sync.Map
}

func (km *keyedMutex) Lock(key string) func() {
	value, _ := km.LoadOrStore(key, &sync.Mutex{})
	mu := value.(*sync.Mutex)
	mu.Lock()
	return mu.Unlock
}
