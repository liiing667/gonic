package jukebox

import (
	"bufio"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dexterlb/mpvipc"
	"github.com/stretchr/testify/require"
)

type fakeEntry struct {
	id   int64
	path string
}

type fakeConn struct {
	mu       sync.Mutex
	entries  []fakeEntry
	nextID   int64
	cur      int
	paused   bool
	seekable bool
	coreIdle bool
	timePos  float64
	volume   float64
	events   chan *mpvipc.Event
	closed   bool
}

func newFakeConn() *fakeConn {
	f := &fakeConn{
		cur:      -1,
		nextID:   1,
		seekable: true,
		coreIdle: true,
		volume:   100,
		// A generous buffer mirrors the real mpvipc event Hub: a 5000-entry
		// loadlist bursts well under this many events, and readEvents drains the
		// channel continuously so command handling never stalls.
		events: make(chan *mpvipc.Event, 65536),
	}
	return f
}

func (f *fakeConn) emit(ev *mpvipc.Event) {
	// Mirror a real mpv connection: events are never dropped, so the barrier
	// synchronization sees every property change in order. readEvents drains
	// this channel continuously, so delivery does not stall command handling.
	f.events <- ev
}

func (f *fakeConn) emitProp(name string, data any) {
	f.emit(&mpvipc.Event{Name: "property-change", Data: data, ExtraData: map[string]any{"name": name}})
}

func (f *fakeConn) path() string {
	if f.cur >= 0 && f.cur < len(f.entries) {
		return f.entries[f.cur].path
	}
	return ""
}

func (f *fakeConn) start(i int) error {
	if i < 0 || i >= len(f.entries) {
		return fmt.Errorf("invalid index")
	}
	f.cur = i
	f.coreIdle = false
	f.timePos = 0
	path := f.entries[i].path
	f.seekable = !strings.Contains(path, "nonseekable")
	f.emitProp("playlist-pos", i)
	f.emitProp("path", path)
	f.emitProp("seekable", f.seekable)
	f.emitProp("time-pos", f.timePos)
	f.emitProp("core-idle", false)
	f.emit(&mpvipc.Event{Name: "start-file", ExtraData: map[string]any{"playlist_pos": float64(i), "playlist_entry_id": float64(f.entries[i].id)}})
	if !strings.HasPrefix(path, "http") {
		if _, err := os.Stat(path); err != nil {
			f.emit(&mpvipc.Event{Name: "end-file", Reason: "error", ExtraData: map[string]any{"playlist_pos": float64(i), "playlist_entry_id": float64(f.entries[i].id)}})
			if i+1 < len(f.entries) {
				f.cur = i + 1
			} else {
				f.cur = -1
				f.coreIdle = true
			}
			f.emitProp("playlist-pos", f.cur)
			f.emitProp("core-idle", f.coreIdle)
			return nil
		}
	}
	load := func() {
		if f.cur != i {
			return // superseded by another entry
		}
		f.emit(&mpvipc.Event{Name: "file-loaded"})
		f.emitProp("path", path)
		f.emitProp("core-idle", false)
	}
	if strings.Contains(path, "slow") {
		go func() {
			time.Sleep(1200 * time.Millisecond)
			f.mu.Lock()
			defer f.mu.Unlock()
			load()
		}()
		return nil
	}
	load()
	return nil
}

func (f *fakeConn) Call(arguments ...interface{}) (interface{}, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	name := arguments[0].(string)
	switch name {
	case "get_property":
		return f.get(arguments[1].(string))
	case "set_property":
		return nil, f.set(arguments[1].(string), arguments[2])
	case "observe_property":
		return nil, nil
	case "loadlist":
		file := arguments[1].(string)
		flag := arguments[2].(string)
		data, err := os.ReadFile(file)
		if err != nil {
			return nil, err
		}
		var paths []string
		sc := bufio.NewScanner(strings.NewReader(string(data)))
		for sc.Scan() {
			if sc.Text() != "" {
				paths = append(paths, sc.Text())
			}
		}
		if flag == "replace" {
			f.entries = nil
			f.cur = -1
			for _, p := range paths {
				f.entries = append(f.entries, fakeEntry{f.nextID, p})
				f.nextID++
			}
			if len(f.entries) > 0 {
				_ = f.start(0)
			} else {
				f.coreIdle = true
				f.emitProp("playlist-count", 0)
				f.emitProp("playlist-pos", -1)
			}
		} else {
			start := len(f.entries)
			for _, p := range paths {
				f.entries = append(f.entries, fakeEntry{f.nextID, p})
				f.nextID++
			}
			if flag == "append-play" && f.cur < 0 && len(f.entries) > 0 {
				_ = f.start(start)
			} else {
				f.emitProp("playlist-count", len(f.entries))
				f.emitProp("playlist-pos", f.cur)
			}
		}
		f.emitProp("playlist-count", len(f.entries))
		return nil, nil
	case "playlist-clear":
		if f.cur >= 0 && f.cur < len(f.entries) {
			f.entries = []fakeEntry{f.entries[f.cur]}
			f.cur = 0
		} else {
			f.entries = nil
			f.cur = -1
			f.coreIdle = true
		}
		f.emitProp("playlist-count", len(f.entries))
		f.emitProp("playlist-pos", f.cur)
		f.emitProp("core-idle", f.coreIdle)
		return nil, nil
	case "playlist-remove":
		i := arguments[1].(int)
		if i < 0 || i >= len(f.entries) {
			return nil, fmt.Errorf("invalid index")
		}
		f.entries = append(f.entries[:i], f.entries[i+1:]...)
		if i < f.cur {
			f.cur--
		} else if i == f.cur && f.cur >= len(f.entries) {
			f.cur = -1
			f.coreIdle = true
		}
		f.emitProp("playlist-count", len(f.entries))
		f.emitProp("playlist-pos", f.cur)
		f.emitProp("core-idle", f.coreIdle)
		return nil, nil
	case "playlist-move":
		a := arguments[1].(int)
		b := arguments[2].(int)
		if a < 0 || a >= len(f.entries) {
			return nil, fmt.Errorf("invalid from")
		}
		e := f.entries[a]
		curEntry := int64(-1)
		if f.cur >= 0 {
			curEntry = f.entries[f.cur].id
		}
		f.entries = append(f.entries[:a], f.entries[a+1:]...)
		// mpv's playlist-move takes the *final* destination index in the list
		// after removal, not an insertion point in the pre-removal list.
		if b > len(f.entries) {
			b = len(f.entries)
		}
		if b < 0 {
			b = 0
		}
		f.entries = append(f.entries[:b], append([]fakeEntry{e}, f.entries[b:]...)...)
		for i, ent := range f.entries {
			if ent.id == curEntry {
				f.cur = i
				break
			}
		}
		f.emitProp("playlist-count", len(f.entries))
		f.emitProp("playlist-pos", f.cur)
		return nil, nil
	case "playlist-play-index":
		return nil, f.start(arguments[1].(int))
	case "seek":
		if !f.seekable {
			return nil, fmt.Errorf("not seekable")
		}
		off := arguments[1].(int)
		f.timePos = float64(off)
		f.emitProp("time-pos", f.timePos)
		return nil, nil
	case "stop":
		f.paused = true
		f.coreIdle = true
		f.cur = -1
		f.emitProp("pause", f.paused)
		f.emitProp("playlist-pos", f.cur)
		f.emitProp("core-idle", f.coreIdle)
		return nil, nil
	}
	return nil, fmt.Errorf("unknown command %q", name)
}

func (f *fakeConn) get(property string) (interface{}, error) {
	switch property {
	case "playlist-pos":
		return f.cur, nil
	case "playlist-count":
		return len(f.entries), nil
	case "pause":
		return f.paused, nil
	case "seekable":
		return f.seekable, nil
	case "time-pos":
		return f.timePos, nil
	case "volume":
		return f.volume, nil
	case "path":
		return f.path(), nil
	case "core-idle":
		return f.coreIdle, nil
	case "mpv-version":
		return "mpv v0.41.0", nil
	}
	if strings.HasPrefix(property, "playlist/") {
		var idx int
		var field string
		if _, err := fmt.Sscanf(property, "playlist/%d/%s", &idx, &field); err == nil {
			if idx >= 0 && idx < len(f.entries) && field == "id" {
				return f.entries[idx].id, nil
			}
		}
	}
	return nil, fmt.Errorf("property unavailable")
}

func (f *fakeConn) set(property string, value any) error {
	switch property {
	case "pause":
		f.paused = value.(bool)
		f.emitProp("pause", f.paused)
	case "volume":
		f.volume = value.(float64)
		f.emitProp("volume", f.volume)
	default:
		return fmt.Errorf("unknown property")
	}
	return nil
}

func (f *fakeConn) Set(property string, value interface{}) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.set(property, value)
}

func (f *fakeConn) Get(property string) (interface{}, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.get(property)
}

func (f *fakeConn) NewEventListener() (chan *mpvipc.Event, chan struct{}) {
	stop := make(chan struct{})
	return f.events, stop
}

func (f *fakeConn) Close() error     { return nil }
func (f *fakeConn) WaitUntilClosed() {}

func newFakeJukebox(f *fakeConn) *Jukebox {
	j := &Jukebox{conn: f}
	j.state = playerState{
		playlistPos:   -1,
		coreIdle:      true,
		volume:        100,
		lastLoadedPos: -1,
		lastEndPos:    -1,
	}
	j.barriers = make(chan *commitBarrier, 4096)
	go j.readEvents(f.events)
	j.refreshState(f)
	return j
}

func TestFakeDuplicatesAndReorder(t *testing.T) {
	f := newFakeConn()
	j := newFakeJukebox(f)
	wd, _ := os.Getwd()
	a := filepath.Join(wd, "testdata", "tr_0.mp3")
	b := filepath.Join(wd, "testdata", "tr_1.mp3")
	c := filepath.Join(wd, "testdata", "tr_2.mp3")

	require.NoError(t, j.SetPlaylist([]string{a, b, a, c}))
	got, err := j.GetPlaylist()
	require.NoError(t, err)
	require.Equal(t, []string{a, b, a, c}, got)

	require.NoError(t, j.SetPlaylist([]string{a, b, c, b}))
	for i := 0; i < 5; i++ {
		st, err := j.GetStatus()
		require.NoError(t, err)
		if st.CurrentIndex == 0 && !st.Playing {
			time.Sleep(2 * time.Millisecond)
		}
	}
	require.NoError(t, j.SkipToPlaylistIndex(3, 1))
	st, err := j.GetStatus()
	require.NoError(t, err)
	require.Equal(t, 3, st.CurrentIndex)
	require.Equal(t, b, st.CurrentFilename)
	require.Equal(t, 1, st.Position)

	require.NoError(t, j.SetPlaylist([]string{b, c, a, b}))
	got, err = j.GetPlaylist()
	require.NoError(t, err)
	require.Equal(t, []string{b, c, a, b}, got)
	st, err = j.GetStatus()
	require.NoError(t, err)
	require.Equal(t, 3, st.CurrentIndex)
	require.Equal(t, b, st.CurrentFilename)
	require.GreaterOrEqual(t, st.Position, 1)
}

func TestFakeBadFile(t *testing.T) {
	f := newFakeConn()
	j := newFakeJukebox(f)
	wd, _ := os.Getwd()
	a := filepath.Join(wd, "testdata", "tr_0.mp3")
	b := filepath.Join(wd, "testdata", "tr_1.mp3")
	bad := "/tmp/surely-missing-fake.mp3"
	require.NoError(t, j.SetPlaylist([]string{a, bad, b}))
	err := j.SkipToPlaylistIndex(1, 0)
	require.Error(t, err)
	st, _ := j.GetStatus()
	require.NotEqual(t, 1, st.CurrentIndex)
}

func TestFakeNonseekable(t *testing.T) {
	f := newFakeConn()
	j := newFakeJukebox(f)
	wd, _ := os.Getwd()
	a := filepath.Join(wd, "testdata", "tr_0.mp3")
	require.NoError(t, j.SetPlaylist([]string{a, "http://nonseekable.example/x"}))
	err := j.SkipToPlaylistIndex(1, 1)
	require.ErrorIs(t, err, ErrNotSeekable)
}

func TestFakeAppendRemoveClear(t *testing.T) {
	f := newFakeConn()
	j := newFakeJukebox(f)
	wd, _ := os.Getwd()
	a := filepath.Join(wd, "testdata", "tr_0.mp3")
	b := filepath.Join(wd, "testdata", "tr_1.mp3")
	c := filepath.Join(wd, "testdata", "tr_2.mp3")

	require.NoError(t, j.SetPlaylist([]string{a, b}))
	require.NoError(t, j.AppendToPlaylist([]string{a, c, a}))
	got, err := j.GetPlaylist()
	require.NoError(t, err)
	require.Equal(t, []string{a, b, a, c, a}, got)

	require.NoError(t, j.RemovePlaylistIndex(3))
	got, err = j.GetPlaylist()
	require.NoError(t, err)
	require.Equal(t, []string{a, b, a, a}, got)

	require.NoError(t, j.ClearPlaylist())
	got, err = j.GetPlaylist()
	require.NoError(t, err)
	require.Empty(t, got)
	st, err := j.GetStatus()
	require.NoError(t, err)
	require.Equal(t, 0, st.Length)
	require.Equal(t, -1, st.CurrentIndex)
	require.False(t, st.Playing)
}

func TestFakeLateSkipSuperseded(t *testing.T) {
	f := newFakeConn()
	j := newFakeJukebox(f)
	wd, _ := os.Getwd()
	a := filepath.Join(wd, "testdata", "tr_0.mp3")
	b := filepath.Join(wd, "testdata", "tr_1.mp3")
	c := filepath.Join(wd, "testdata", "tr_2.mp3")
	slow := "http://slow.example/stream"

	require.NoError(t, j.SetPlaylist([]string{a, slow, b, c}))
	first := make(chan error, 1)
	go func() { first <- j.SkipToPlaylistIndex(1, 0) }()
	time.Sleep(100 * time.Millisecond)
	require.NoError(t, j.SkipToPlaylistIndex(2, 0))
	err := <-first
	require.ErrorIs(t, err, ErrPlaybackSuperseded)
	st, _ := j.GetStatus()
	require.Equal(t, 2, st.CurrentIndex)
	require.Equal(t, b, st.CurrentFilename)
}

func TestFakePauseWhileSlowLoad(t *testing.T) {
	f := newFakeConn()
	j := newFakeJukebox(f)
	wd, _ := os.Getwd()
	a := filepath.Join(wd, "testdata", "tr_0.mp3")
	slow := "http://slow.example/stream"
	require.NoError(t, j.SetPlaylist([]string{a, slow}))
	done := make(chan error, 1)
	go func() { done <- j.SkipToPlaylistIndex(1, 0) }()
	time.Sleep(100 * time.Millisecond)
	start := time.Now()
	require.NoError(t, j.Pause())
	require.Less(t, time.Since(start), 500*time.Millisecond)
	st, _ := j.GetStatus()
	require.False(t, st.Playing)
	<-done
}

func TestFakeFourTerminalsTwentyOps(t *testing.T) {
	f := newFakeConn()
	j := newFakeJukebox(f)
	wd, _ := os.Getwd()
	a := filepath.Join(wd, "testdata", "tr_0.mp3")
	b := filepath.Join(wd, "testdata", "tr_1.mp3")
	c := filepath.Join(wd, "testdata", "tr_2.mp3")

	var wg sync.WaitGroup
	errs := make(chan error, 64)
	start := time.Now()
	for term := 0; term < 4; term++ {
		wg.Add(1)
		go func(term int) {
			defer wg.Done()
			for i := 0; i < 5; i++ {
				if err := j.SetPlaylist([]string{a, b, c}); err != nil {
					errs <- err
					return
				}
				if list, err := j.GetPlaylist(); err != nil || len(list) != 3 {
					errs <- fmt.Errorf("list: %v %v", list, err)
					return
				}
				if st, err := j.GetStatus(); err != nil || st.Length != 3 {
					errs <- fmt.Errorf("status: %v %v", st, err)
					return
				}
				err := j.SkipToPlaylistIndex((term+i)%3, 0)
				if err != nil && !errors.Is(err, ErrPlaybackSuperseded) {
					errs <- err
					return
				}
			}
		}(term)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	require.Less(t, time.Since(start), 2*time.Second)
}
