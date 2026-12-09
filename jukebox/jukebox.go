// author: AlexKraak (https://github.com/alexkraak/)
// author: sentriz (https://github.com/sentriz/)

package jukebox

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/dexterlb/mpvipc"
)

var (
	ErrMPVTimeout         = fmt.Errorf("mpv not responding")
	ErrMPVNeverStarted    = fmt.Errorf("mpv never started")
	ErrMPVTooOld          = fmt.Errorf("mpv too old")
	ErrPlaylistIndex      = errors.New("playlist index out of range")
	ErrPlaybackSuperseded = errors.New("playback request superseded")
	ErrNotSeekable        = errors.New("stream is not seekable")
	ErrTargetNotCurrent   = errors.New("requested playlist entry did not become current")
	ErrTargetFailedToLoad = errors.New("requested playlist entry failed to load")
)

const (
	pollInterval  = 2 * time.Millisecond
	loadTimeout   = 10 * time.Second
	settleTimeout = 10 * time.Second
	seekTimeout   = 2 * time.Second

	seekTolerance = 1.0 // seconds; mpv may select the nearest seekable point
)

func MPVArg(k string, v any) string {
	if v, ok := v.(bool); ok {
		if v {
			return fmt.Sprintf("%s=yes", k)
		}
		return fmt.Sprintf("%s=no", k)
	}
	return fmt.Sprintf("%s=%v", k, v)
}

// Jukebox is the shared local player. It keeps an authoritative copy of the
// queue and mirrors the few properties it needs from mpv. Client-facing reads
// therefore never have to decode mpv's (potentially very large) playlist
// property, and duplicate paths retain their identity.
type ipcConn interface {
	Call(arguments ...interface{}) (interface{}, error)
	Get(property string) (interface{}, error)
	Set(property string, value interface{}) error
	NewEventListener() (chan *mpvipc.Event, chan struct{})
	Close() error
	WaitUntilClosed()
}

type Jukebox struct {
	cmd  *exec.Cmd
	conn ipcConn

	// mu protects the queue and the request generations.
	mu          sync.RWMutex
	queue       []string
	queueGen    uint64
	pauseGen    uint64
	pauseIntent bool

	// opMu serialises queue-changing command sequences. It is deliberately not
	// held while waiting for a slow source to load, so pause/play remain
	// responsive.
	opMu sync.Mutex

	// stateMu protects playerState. All mutating writes happen on the event
	// reader goroutine (raw events plus authoritative commit barriers); client
	// reads take the read lock for a consistent snapshot.
	stateMu sync.RWMutex
	state   playerState

	eventsStop chan struct{}

	// barriers carries authoritative state commits onto the event-reader
	// goroutine. The reader also selects on the raw mpv event channel, so a
	// commit is never applied ahead of an event that was already queued when
	// the command returned; once the commit's done channel fires, the cached
	// snapshot has converged.
	barriers chan *commitBarrier
}

// commitBarrier applies an authoritative state update on the event-reader
// goroutine, after all events queued ahead of it have been handled.
type commitBarrier struct {
	apply func(*playerState)
	done  chan struct{}
}

type playerState struct {
	playlistPos   int
	playlistCount int
	paused        bool
	coreIdle      bool
	seekable      bool
	timePos       float64
	volume        float64
	path          string

	fileLoadedSeq uint64
	endFileSeq    uint64

	pendingStartPos int
	pendingStartID  int64
	lastLoadedPos   int
	lastLoadedID    int64
	lastLoadedPath  string

	lastEndPos    int
	lastEndID     int64
	lastEndReason string
}

type loadSnapshot struct {
	fileLoadedSeq uint64
	endFileSeq    uint64
}

func New() *Jukebox {
	return &Jukebox{}
}

func (j *Jukebox) Start(ctx context.Context, sockPath string, mpvExtraArgs []string) error {
	const mpvName = "mpv"
	if _, err := exec.LookPath(mpvName); err != nil {
		return fmt.Errorf("look path: %w. did you forget to install it?", err)
	}

	var mpvArgs []string
	mpvArgs = append(mpvArgs, "--idle", "--no-config", "--no-video", MPVArg("--audio-display", "no"), MPVArg("--input-ipc-server", sockPath))
	mpvArgs = append(mpvArgs, mpvExtraArgs...)

	cmd := exec.CommandContext(ctx, mpvName, mpvArgs...)
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start mpv process: %w", err)
	}
	j.cmd = cmd

	ok := waitUntil(5*time.Second, func() bool {
		_, err := os.Stat(sockPath)
		return err == nil
	})
	if !ok {
		_ = cmd.Process.Kill()
		return ErrMPVNeverStarted
	}

	conn := mpvipc.NewConnection(sockPath)
	if err := conn.Open(); err != nil {
		_ = cmd.Process.Kill()
		return fmt.Errorf("open connection: %w", err)
	}

	cleanup := func() {
		_ = conn.Close()
		_ = cmd.Process.Kill()
	}

	var mpvVersionStr string
	if err := getDecode(conn, &mpvVersionStr, "mpv-version"); err != nil {
		cleanup()
		return fmt.Errorf("get mpv version: %w", err)
	}
	if major, minor, patch := parseMPVVersion(mpvVersionStr); major == 0 && minor < 34 {
		cleanup()
		return fmt.Errorf("%w: v0.34.0+ required, found v%d.%d.%d", ErrMPVTooOld, major, minor, patch)
	}

	// Register the event listener before starting to observe properties. The
	// listener lives for the whole process lifetime, so an operation never has
	// to race with event registration.
	events, stopEvents := conn.NewEventListener()
	time.Sleep(time.Millisecond) // let ListenForEvents register with the hub

	// Authoritative commits and raw events are both consumed by one goroutine,
	// establishing a single ordering point for every playerState mutation.
	j.barriers = make(chan *commitBarrier, 4096)

	observed := []struct {
		id   int64
		name string
	}{
		{1, "seekable"},
		{2, "pause"},
		{3, "time-pos"},
		{4, "playlist-pos"},
		{5, "playlist-count"},
		{6, "volume"},
		{7, "path"},
		{8, "core-idle"},
	}
	for _, ob := range observed {
		if _, err := conn.Call("observe_property", ob.id, ob.name); err != nil {
			// Not all mpv builds expose every property. Reads still work; the
			// state is seeded directly below.
			continue
		}
	}

	j.mu.Lock()
	j.conn = conn
	j.mu.Unlock()

	j.stateMu.Lock()
	j.state = playerState{
		playlistPos:   -1,
		playlistCount: 0,
		paused:        false,
		coreIdle:      true,
		seekable:      false,
		timePos:       0,
		volume:        100,
		lastLoadedPos: -1,
		lastEndPos:    -1,
	}
	j.stateMu.Unlock()

	go j.readEvents(events)
	j.refreshState(conn)
	j.eventsStop = stopEvents

	go j.waitProcess(conn)
	return nil
}

func (j *Jukebox) waitProcess(conn *mpvipc.Connection) {
	_ = j.cmd.Wait()
	if j.eventsStop != nil {
		close(j.eventsStop)
	}
	_ = conn.Close()
	conn.WaitUntilClosed()
}

// readEvents is the single writer of playerState. It gives raw mpv events
// strict priority over authoritative commits: before handling a barrier it
// drains every event already buffered. A barrier is only enqueued after its
// command returned, at which point all events the command produced are already
// sitting in the events channel, so the barrier can never be applied ahead of
// them. Once the barrier's done channel fires, the cached snapshot has
// converged to the post-command state.
func (j *Jukebox) readEvents(events <-chan *mpvipc.Event) {
	for {
		// Strict priority: drain every event already buffered before applying a
		// barrier. This non-blocking check is what guarantees a barrier never
		// overtakes an event that was in flight when its command returned.
		select {
		case ev, ok := <-events:
			if !ok {
				return
			}
			if ev != nil {
				j.handleEvent(ev)
			}
			continue
		default:
		}

		// Nothing immediately available: block for either a new event or a
		// queued authoritative commit.
		select {
		case ev, ok := <-events:
			if !ok {
				return
			}
			if ev != nil {
				j.handleEvent(ev)
			}
		case b := <-j.barriers:
			j.stateMu.Lock()
			b.apply(&j.state)
			j.stateMu.Unlock()
			close(b.done)
		}
	}
}

// commitState enqueues an authoritative update after every event currently in
// flight and blocks until the event reader has applied it. Callers must not hold
// stateMu; the update runs on the reader goroutine.
func (j *Jukebox) commitState(apply func(*playerState)) {
	if j.barriers == nil {
		j.stateMu.Lock()
		apply(&j.state)
		j.stateMu.Unlock()
		return
	}
	b := &commitBarrier{apply: apply, done: make(chan struct{})}
	j.barriers <- b
	<-b.done
}

func (j *Jukebox) handleEvent(ev *mpvipc.Event) {
	j.stateMu.Lock()
	defer j.stateMu.Unlock()

	switch ev.Name {
	case "property-change":
		name, _ := ev.ExtraData["name"].(string)
		switch name {
		case "playlist-pos":
			if n, ok := asInt(ev.Data); ok {
				j.state.playlistPos = n
			}
		case "playlist-count":
			if n, ok := asInt(ev.Data); ok {
				j.state.playlistCount = n
			}
		case "pause":
			if b, ok := ev.Data.(bool); ok {
				j.state.paused = b
			}
		case "core-idle":
			if b, ok := ev.Data.(bool); ok {
				j.state.coreIdle = b
			}
		case "seekable":
			if b, ok := ev.Data.(bool); ok {
				j.state.seekable = b
			}
		case "time-pos":
			if j.state.playlistPos < 0 {
				// A position reported after the player stopped is stale; keep
				// an empty player at zero instead of resurrecting progress.
				j.state.timePos = 0
			} else if f, ok := asFloat(ev.Data); ok {
				j.state.timePos = f
			} else {
				j.state.timePos = 0
			}
		case "volume":
			if f, ok := asFloat(ev.Data); ok {
				j.state.volume = f
			}
		case "path":
			// Only accept a path while there is a current entry. During
			// stop/clear mpv may still emit a trailing path property event
			// after the position has already gone to -1; honouring it would
			// resurrect a stale path on an empty player.
			if j.state.playlistPos < 0 {
				j.state.path = ""
			} else if s, ok := ev.Data.(string); ok {
				j.state.path = s
			} else {
				j.state.path = ""
			}
		}
	case "start-file":
		j.state.pendingStartPos = -1
		j.state.pendingStartID = 0
		if n, ok := asInt(ev.ExtraData["playlist_pos"]); ok {
			j.state.pendingStartPos = n
		}
		if n, ok := asInt(ev.ExtraData["playlist_entry_id"]); ok {
			j.state.pendingStartID = int64(n)
		}
	case "file-loaded":
		j.state.fileLoadedSeq++
		j.state.lastLoadedPos = j.state.pendingStartPos
		if n, ok := asInt(ev.ExtraData["playlist_pos"]); ok {
			j.state.lastLoadedPos = n
		}
		if j.state.lastLoadedPos < 0 {
			j.state.lastLoadedPos = j.state.playlistPos
		}
		j.state.lastLoadedID = j.state.pendingStartID
		if n, ok := asInt(ev.ExtraData["playlist_entry_id"]); ok {
			j.state.lastLoadedID = int64(n)
		}
		j.state.lastLoadedPath = j.state.path
	case "end-file":
		j.state.endFileSeq++
		j.state.lastEndPos = j.state.playlistPos
		if n, ok := asInt(ev.ExtraData["playlist_pos"]); ok {
			j.state.lastEndPos = n
		}
		j.state.lastEndID = 0
		if n, ok := asInt(ev.ExtraData["playlist_entry_id"]); ok {
			j.state.lastEndID = int64(n)
		}
		j.state.lastEndReason = ev.Reason
	}
}

func (j *Jukebox) refreshState(conn ipcConn) {
	pos := -1
	count := 0
	paused := false
	coreIdle := true
	seekable := false
	timePos := 0.0
	volume := 100.0
	path := ""
	_ = getDecode(conn, &pos, "playlist-pos")
	_ = getDecode(conn, &count, "playlist-count")
	_ = getDecode(conn, &paused, "pause")
	_ = getDecode(conn, &coreIdle, "core-idle")
	_ = getDecode(conn, &seekable, "seekable")
	_ = getDecode(conn, &timePos, "time-pos")
	_ = getDecode(conn, &volume, "volume")
	_ = getDecode(conn, &path, "path")

	j.stateMu.Lock()
	defer j.stateMu.Unlock()
	j.state.playlistPos = pos
	j.state.playlistCount = count
	j.state.paused = paused
	j.state.coreIdle = coreIdle
	j.state.seekable = seekable
	j.state.timePos = timePos
	j.state.volume = volume
	j.state.path = path
}

func (j *Jukebox) GetPlaylist() ([]string, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	if j.conn == nil {
		return nil, ErrMPVNeverStarted
	}
	items := make([]string, len(j.queue))
	copy(items, j.queue)
	return items, nil
}

// GetPlaylistAndStatus returns the queue, the current entry, the playback
// state and the position from one consistent snapshot. Clients that render the
// whole jukebox view should use this rather than separate GetPlaylist and
// GetStatus calls, which could straddle a concurrent queue replacement.
func (j *Jukebox) GetPlaylistAndStatus() ([]string, *Status, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	if j.conn == nil {
		return nil, nil, ErrMPVNeverStarted
	}

	j.stateMu.RLock()
	s := j.state
	j.stateMu.RUnlock()

	items := make([]string, len(j.queue))
	copy(items, j.queue)

	status := &Status{
		Length:   len(j.queue),
		GainPct:  int(s.volume),
		Position: int(math.Max(0, s.timePos)),
	}
	idx := s.playlistPos
	if idx >= 0 && idx < len(j.queue) {
		status.CurrentIndex = idx
		status.CurrentFilename = j.queue[idx]
		status.Playing = !s.paused && !s.coreIdle
	} else {
		status.CurrentIndex = -1
	}
	return items, status, nil
}

func (j *Jukebox) SetPlaylist(items []string) error {
	norm := make([]string, len(items))
	for i, item := range items {
		norm[i] = normalizeItem(item)
	}

	j.opMu.Lock()
	defer j.opMu.Unlock()

	j.mu.Lock()
	conn := j.conn
	if conn == nil {
		j.mu.Unlock()
		return ErrMPVNeverStarted
	}

	oldPos, _ := getIntProperty(conn, "playlist-pos")
	if oldPos < 0 || oldPos >= len(j.queue) {
		oldPos = -1
	}
	wasPaused, pauseErr := getBoolProperty(conn, "pause")
	if pauseErr != nil {
		j.stateMu.RLock()
		wasPaused = j.state.paused
		j.stateMu.RUnlock()
	}

	curPath := ""
	curRank := 0
	if oldPos >= 0 {
		curPath = j.queue[oldPos]
		// Zero-based rank: how many entries with the same path precede the
		// current one. This distinguishes the exact duplicate occurrence (the
		// 2nd 'a' has rank 1) without counting the current entry itself.
		for i := 0; i < oldPos; i++ {
			if j.queue[i] == curPath {
				curRank++
			}
		}
	}

	newCurrent := -1
	if oldPos >= 0 {
		var occurrences []int
		for i, item := range norm {
			if item == curPath {
				occurrences = append(occurrences, i)
			}
		}
		if len(occurrences) > 0 {
			rank := curRank
			if rank >= len(occurrences) {
				rank = len(occurrences) - 1
			}
			if rank < 0 {
				rank = 0
			}
			// Keep the exact occurrence that was playing, not merely the
			// first path that happens to match it.
			newCurrent = occurrences[rank]
		}
	}

	desiredPos := -1
	if len(norm) > 0 {
		if newCurrent >= 0 {
			desiredPos = newCurrent
		} else {
			desiredPos = 0
		}
	}

	j.queueGen++
	gen := j.queueGen
	myPauseGen := j.pauseGen

	var err error
	switch {
	case len(norm) == 0:
		err = j.clearPlaybackLocked(conn)
	case newCurrent < 0:
		err = j.replacePlaylistLocked(conn, norm, wasPaused)
	default:
		err = j.rebuildAroundCurrentLocked(conn, norm, newCurrent, wasPaused)
	}
	j.mu.Unlock()
	if err != nil {
		return err
	}

	if err := j.waitForPlaylist(conn, len(norm), desiredPos, settleTimeout); err != nil {
		return err
	}

	j.mu.Lock()
	if j.queueGen == gen {
		j.queue = norm
	}
	pauseUnchanged := j.pauseGen == myPauseGen
	j.mu.Unlock()

	count := len(norm)
	pos := desiredPos
	path := ""
	if pos >= 0 && pos < count {
		path = norm[pos]
	}
	resetTime := desiredPos < 0 || newCurrent < 0
	j.commitState(func(s *playerState) {
		s.playlistCount = count
		s.playlistPos = pos
		if pauseUnchanged {
			s.paused = wasPaused
		}
		s.coreIdle = pos < 0
		s.path = path
		if resetTime {
			s.timePos = 0
		}
	})
	return nil
}

func (j *Jukebox) replacePlaylistLocked(conn ipcConn, items []string, wasPaused bool) error {
	tmp, cleanup, err := tmp()
	if err != nil {
		return fmt.Errorf("create temp file: %w", err)
	}
	defer cleanup()

	if err := writeItems(tmp, items); err != nil {
		return fmt.Errorf("write playlist: %w", err)
	}
	if _, err := conn.Call("loadlist", tmp.Name(), "replace"); err != nil {
		return fmt.Errorf("load list: %w", err)
	}
	if err := conn.Set("pause", wasPaused); err != nil {
		return fmt.Errorf("restore pause: %w", err)
	}
	return nil
}

func (j *Jukebox) rebuildAroundCurrentLocked(conn ipcConn, items []string, current int, wasPaused bool) error {
	tmp, cleanup, err := tmp()
	if err != nil {
		return fmt.Errorf("create temp file: %w", err)
	}
	defer cleanup()

	others := make([]string, 0, len(items)-1)
	for i, item := range items {
		if i == current {
			continue
		}
		others = append(others, item)
	}
	if err := writeItems(tmp, others); err != nil {
		return fmt.Errorf("write playlist: %w", err)
	}

	if _, err := conn.Call("playlist-clear"); err != nil { // leaves the current entry at index 0
		return fmt.Errorf("clear playlist: %w", err)
	}
	if len(others) > 0 {
		if _, err := conn.Call("loadlist", tmp.Name(), "append"); err != nil {
			return fmt.Errorf("load list: %w", err)
		}
	}
	if current > 0 {
		// The retained current entry sits at index 0; move it to its final
		// position. mpv's playlist-move index2 is the destination index in the
		// resulting list, so the target is simply `current`.
		if _, err := conn.Call("playlist-move", 0, current); err != nil {
			return fmt.Errorf("playlist move: %w", err)
		}
	}
	if err := conn.Set("pause", wasPaused); err != nil {
		return fmt.Errorf("restore pause: %w", err)
	}
	return nil
}

func (j *Jukebox) clearPlaybackLocked(conn ipcConn) error {
	if _, err := conn.Call("stop"); err != nil {
		return fmt.Errorf("stop: %w", err)
	}
	if _, err := conn.Call("playlist-clear"); err != nil {
		return fmt.Errorf("clear playlist: %w", err)
	}
	return nil
}

func (j *Jukebox) AppendToPlaylist(items []string) error {
	norm := make([]string, len(items))
	for i, item := range items {
		norm[i] = normalizeItem(item)
	}
	if len(norm) == 0 {
		return nil
	}

	j.opMu.Lock()
	defer j.opMu.Unlock()

	j.mu.Lock()
	conn := j.conn
	if conn == nil {
		j.mu.Unlock()
		return ErrMPVNeverStarted
	}
	oldLen := len(j.queue)
	oldPos, _ := getIntProperty(conn, "playlist-pos")
	if oldPos < 0 || oldPos >= oldLen {
		oldPos = -1
	}
	wasPaused, pauseErr := getBoolProperty(conn, "pause")
	if pauseErr != nil {
		j.stateMu.RLock()
		wasPaused = j.state.paused
		j.stateMu.RUnlock()
	}

	j.queueGen++
	gen := j.queueGen
	myPauseGen := j.pauseGen

	tmp, cleanup, err := tmp()
	if err != nil {
		j.mu.Unlock()
		return fmt.Errorf("create temp file: %w", err)
	}
	defer cleanup()
	if err := writeItems(tmp, norm); err != nil {
		j.mu.Unlock()
		return fmt.Errorf("write playlist: %w", err)
	}

	flag := "append"
	if oldLen == 0 {
		flag = "append-play"
	}
	if _, err := conn.Call("loadlist", tmp.Name(), flag); err != nil {
		j.mu.Unlock()
		return fmt.Errorf("load list: %w", err)
	}
	if err := conn.Set("pause", wasPaused); err != nil {
		j.mu.Unlock()
		return fmt.Errorf("restore pause: %w", err)
	}
	j.mu.Unlock()

	desiredPos := oldPos
	if oldLen == 0 {
		desiredPos = 0
	}
	if err := j.waitForPlaylist(conn, oldLen+len(norm), desiredPos, settleTimeout); err != nil {
		return err
	}

	// For a non-empty queue the currently playing entry must not move.
	pos := desiredPos
	if oldLen > 0 {
		if p, err := getIntProperty(conn, "playlist-pos"); err == nil {
			pos = p
		}
	}

	j.mu.Lock()
	if j.queueGen == gen {
		j.queue = append(j.queue, norm...)
	}
	pauseUnchanged := j.pauseGen == myPauseGen
	newCount := oldLen + len(norm)
	newPath := ""
	if pos >= 0 && pos < newCount {
		newPath = j.queue[pos]
	}
	j.mu.Unlock()

	j.commitState(func(s *playerState) {
		s.playlistCount = newCount
		s.playlistPos = pos
		if pauseUnchanged {
			s.paused = wasPaused
		}
		s.coreIdle = pos < 0
		// Publish the authoritative path/position via the barrier so it cannot
		// be overwritten by a property event still in flight when the call
		// returns.
		if pos >= 0 {
			s.path = newPath
			if oldLen == 0 {
				s.timePos = 0
			}
		}
	})
	return nil
}

func (j *Jukebox) RemovePlaylistIndex(i int) error {
	j.opMu.Lock()
	defer j.opMu.Unlock()

	j.mu.Lock()
	conn := j.conn
	if conn == nil {
		j.mu.Unlock()
		return ErrMPVNeverStarted
	}
	oldLen := len(j.queue)
	if i < 0 || i >= oldLen {
		j.mu.Unlock()
		return ErrPlaylistIndex
	}
	oldPos, _ := getIntProperty(conn, "playlist-pos")
	if oldPos < 0 || oldPos >= oldLen {
		oldPos = -1
	}
	wasPaused, pauseErr := getBoolProperty(conn, "pause")
	if pauseErr != nil {
		j.stateMu.RLock()
		wasPaused = j.state.paused
		j.stateMu.RUnlock()
	}

	j.queueGen++
	gen := j.queueGen
	myPauseGen := j.pauseGen
	if _, err := conn.Call("playlist-remove", i); err != nil {
		j.mu.Unlock()
		return fmt.Errorf("playlist remove: %w", err)
	}
	if err := conn.Set("pause", wasPaused); err != nil {
		j.mu.Unlock()
		return fmt.Errorf("restore pause: %w", err)
	}
	j.mu.Unlock()

	newLen := oldLen - 1
	desiredPos := oldPos
	switch {
	case oldPos < 0:
		desiredPos = -1
	case i < oldPos:
		desiredPos = oldPos - 1
	case i == oldPos:
		if newLen == 0 || oldPos >= newLen {
			desiredPos = -1
		}
	}
	if err := j.waitForPlaylist(conn, newLen, desiredPos, 200*time.Millisecond); err != nil {
		// Removing the current entry which is also the last entry is
		// implementation-dependent in mpv (it may stop or select the previous
		// entry). The count is authoritative; if it reached the expected value
		// but the position did not, fall back briefly to the real position
		// instead of failing a successful removal.
		if count, countErr := getIntProperty(conn, "playlist-count"); countErr == nil && count == newLen {
			deadline := time.Now().Add(100 * time.Millisecond)
			for {
				p, posErr := getIntProperty(conn, "playlist-pos")
				if posErr == nil && (p < 0 || p < newLen) {
					desiredPos = p
					break
				}
				if time.Now().After(deadline) {
					desiredPos = -1
					break
				}
				time.Sleep(pollInterval)
			}
		} else {
			return err
		}
	}

	j.mu.Lock()
	if j.queueGen == gen {
		j.queue = append(j.queue[:i], j.queue[i+1:]...)
	}
	newPath := ""
	if desiredPos >= 0 && desiredPos < len(j.queue) {
		newPath = j.queue[desiredPos]
	}
	pauseUnchanged := j.pauseGen == myPauseGen
	j.mu.Unlock()

	j.commitState(func(s *playerState) {
		s.playlistCount = newLen
		s.playlistPos = desiredPos
		if pauseUnchanged {
			s.paused = wasPaused
		}
		s.coreIdle = desiredPos < 0
		s.path = newPath
	})
	return nil
}

func (j *Jukebox) SkipToPlaylistIndex(i int, offsetSecs int) error {
	if offsetSecs < 0 {
		offsetSecs = 0
	}

	j.opMu.Lock()
	j.mu.Lock()
	conn := j.conn
	if conn == nil {
		j.mu.Unlock()
		j.opMu.Unlock()
		return ErrMPVNeverStarted
	}
	if i < 0 || i >= len(j.queue) {
		j.mu.Unlock()
		j.opMu.Unlock()
		return ErrPlaylistIndex
	}
	targetPath := j.queue[i]
	curPos, _ := getIntProperty(conn, "playlist-pos")
	sameEntry := curPos == i
	wasPaused, pauseErr := getBoolProperty(conn, "pause")
	if pauseErr != nil {
		j.stateMu.RLock()
		wasPaused = j.state.paused
		j.stateMu.RUnlock()
	}

	entryID, haveEntryID := playlistEntryID(conn, i)

	j.queueGen++
	gen := j.queueGen
	myPauseGen := j.pauseGen
	snap := j.loadSnapshot()

	// Re-confirming the entry that is already current, without an offset, must
	// not touch playback at all. Play/pause remains whatever the user last
	// asked for and the in-progress position is preserved, so a stale duplicate
	// request can never restart the track or flip a paused player into playing.
	if sameEntry && offsetSecs == 0 {
		curPath, _ := getStringProperty(conn, "path")
		if curPath == "" || samePath(curPath, targetPath) {
			paused := wasPaused
			j.mu.Unlock()
			j.opMu.Unlock()
			j.commitState(func(s *playerState) {
				s.playlistPos = i
				s.path = targetPath
				s.paused = paused
				s.coreIdle = false
			})
			return nil
		}
		// The position says current but the path disagrees (an in-flight load
		// has not settled). Fall through and treat it like a fresh selection so
		// we wait for the real entry rather than reporting the wrong one.
	}

	if offsetSecs > 0 {
		if err := conn.Set("pause", true); err != nil {
			j.mu.Unlock()
			j.opMu.Unlock()
			return fmt.Errorf("pause: %w", err)
		}
	}
	if !sameEntry {
		if _, err := conn.Call("playlist-play-index", i); err != nil {
			j.mu.Unlock()
			j.opMu.Unlock()
			j.restorePause(gen, myPauseGen, wasPaused)
			return fmt.Errorf("playlist play index: %w", err)
		}
	}
	j.mu.Unlock()
	j.opMu.Unlock()

	if !sameEntry {
		if err := j.waitForTargetLoad(gen, snap, i, targetPath, entryID, haveEntryID, loadTimeout); err != nil {
			j.restorePause(gen, myPauseGen, wasPaused)
			return err
		}
	}

	// Commit the position change. This section is serialised with other queue
	// commands so a stale seek can never be applied to an entry that another
	// client subsequently selected.
	j.opMu.Lock()
	j.mu.Lock()
	if j.queueGen != gen {
		j.mu.Unlock()
		j.opMu.Unlock()
		return ErrPlaybackSuperseded
	}
	pos, posErr := getIntProperty(conn, "playlist-pos")
	if posErr != nil || pos != i {
		j.mu.Unlock()
		j.opMu.Unlock()
		j.restorePause(gen, myPauseGen, wasPaused)
		return fmt.Errorf("%w: current index is %d", ErrTargetNotCurrent, pos)
	}
	path, pathErr := getStringProperty(conn, "path")
	if pathErr == nil && path != "" && !samePath(path, targetPath) {
		j.mu.Unlock()
		j.opMu.Unlock()
		j.restorePause(gen, myPauseGen, wasPaused)
		return fmt.Errorf("%w: current path is %q", ErrTargetNotCurrent, path)
	}

	didSeek := false
	needSeek := offsetSecs > 0
	if needSeek {
		seekable, err := getBoolProperty(conn, "seekable")
		switch {
		case err != nil || !seekable:
			if offsetSecs > 0 {
				j.mu.Unlock()
				j.opMu.Unlock()
				j.restorePause(gen, myPauseGen, wasPaused)
				return ErrNotSeekable
			}
			// A non-seekable source is fine when no offset was requested; do
			// not force a restart that cannot happen.
		default:
			if _, err := conn.Call("seek", offsetSecs, "absolute"); err != nil {
				j.mu.Unlock()
				j.opMu.Unlock()
				j.restorePause(gen, myPauseGen, wasPaused)
				return fmt.Errorf("seek: %w", err)
			}
			didSeek = true
		}
	}
	j.mu.Unlock()
	j.opMu.Unlock()

	if didSeek {
		if err := j.waitForPosition(gen, offsetSecs); err != nil {
			j.restorePause(gen, myPauseGen, wasPaused)
			return err
		}
	}

	j.opMu.Lock()
	j.mu.Lock()
	if j.queueGen != gen {
		j.mu.Unlock()
		j.opMu.Unlock()
		return ErrPlaybackSuperseded
	}
	desiredPaused := false
	if j.pauseGen == myPauseGen {
		// The skip itself owns the play/pause transition: start playback.
		if err := conn.Set("pause", false); err != nil {
			j.mu.Unlock()
			j.opMu.Unlock()
			return fmt.Errorf("play: %w", err)
		}
	} else {
		// A user changed pause/play while we were waiting for the source; keep
		// their latest instruction rather than overriding it.
		desiredPaused = j.pauseIntent
		if err := conn.Set("pause", desiredPaused); err != nil {
			j.mu.Unlock()
			j.opMu.Unlock()
			return fmt.Errorf("restore pause: %w", err)
		}
	}
	j.mu.Unlock()
	j.opMu.Unlock()

	j.mu.RLock()
	count := len(j.queue)
	j.mu.RUnlock()
	resetTime := didSeek || offsetSecs == 0
	j.commitState(func(s *playerState) {
		s.playlistCount = count
		s.playlistPos = i
		s.path = targetPath
		s.paused = desiredPaused
		s.coreIdle = false
		if resetTime {
			s.timePos = float64(offsetSecs)
		}
	})
	return nil
}

func (j *Jukebox) waitForTargetLoad(gen uint64, snap loadSnapshot, target int, targetPath string, targetID int64, haveID bool, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		j.stateMu.RLock()
		s := j.state
		j.stateMu.RUnlock()

		if s.fileLoadedSeq > snap.fileLoadedSeq && loadedEventMatches(s, target, targetPath, targetID, haveID) {
			if err := j.verifyCurrent(gen, target, targetPath); err != nil {
				return err
			}
			return nil
		}
		if s.endFileSeq > snap.endFileSeq && failedEndEventMatches(s, target, targetID, haveID) {
			return fmt.Errorf("%w: %s", ErrTargetFailedToLoad, s.lastEndReason)
		}
		j.mu.RLock()
		changed := j.queueGen != gen
		j.mu.RUnlock()
		if changed {
			return ErrPlaybackSuperseded
		}
		if time.Now().After(deadline) {
			return ErrMPVTimeout
		}
		time.Sleep(pollInterval)
	}
}

func loadedEventMatches(s playerState, target int, targetPath string, targetID int64, haveID bool) bool {
	if haveID && s.lastLoadedID != 0 {
		// Playlist entry IDs are unique. If the event names our entry, it is
		// authoritative even if mpv's position/path properties have not
		// caught up yet.
		return s.lastLoadedID == targetID
	}
	pos := s.lastLoadedPos
	if pos < 0 {
		pos = s.playlistPos
	}
	if pos != target {
		return false
	}
	if targetPath == "" {
		return true
	}
	return samePath(s.lastLoadedPath, targetPath) || samePath(s.path, targetPath)
}

func failedEndEventMatches(s playerState, target int, targetID int64, haveID bool) bool {
	if s.lastEndReason != "error" && s.lastEndReason != "unknown" {
		return false
	}
	if haveID && s.lastEndID != 0 {
		return s.lastEndID == targetID
	}
	return s.lastEndPos == target
}

func (j *Jukebox) verifyCurrent(gen uint64, target int, targetPath string) error {
	deadline := time.Now().Add(200 * time.Millisecond)
	var lastPos int
	for {
		j.mu.RLock()
		changed := j.queueGen != gen
		conn := j.conn
		j.mu.RUnlock()
		if changed {
			return ErrPlaybackSuperseded
		}
		if conn == nil {
			return ErrMPVNeverStarted
		}
		pos, err := getIntProperty(conn, "playlist-pos")
		if err == nil && pos == target {
			path, pathErr := getStringProperty(conn, "path")
			if pathErr == nil && path != "" && !samePath(path, targetPath) {
				return fmt.Errorf("%w: current path is %q", ErrTargetNotCurrent, path)
			}
			return nil
		}
		if err == nil {
			lastPos = pos
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%w: current index is %d", ErrTargetNotCurrent, lastPos)
		}
		time.Sleep(pollInterval)
	}
}

func (j *Jukebox) waitForPosition(gen uint64, want int) error {
	deadline := time.Now().Add(seekTimeout)
	for {
		j.mu.RLock()
		changed := j.queueGen != gen
		conn := j.conn
		j.mu.RUnlock()
		if changed {
			return ErrPlaybackSuperseded
		}
		if conn == nil {
			return ErrMPVNeverStarted
		}
		var pos float64
		if err := getDecode(conn, &pos, "time-pos"); err == nil {
			if math.Abs(pos-float64(want)) <= seekTolerance {
				j.commitState(func(s *playerState) { s.timePos = pos })
				return nil
			}
		}
		if time.Now().After(deadline) {
			return ErrMPVTimeout
		}
		time.Sleep(pollInterval)
	}
}

func (j *Jukebox) restorePause(gen, pauseGen uint64, wasPaused bool) {
	j.opMu.Lock()
	defer j.opMu.Unlock()
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.conn == nil || j.queueGen != gen || j.pauseGen != pauseGen {
		return
	}
	_ = j.conn.Set("pause", wasPaused)
	j.commitState(func(s *playerState) { s.paused = wasPaused })
}

func (j *Jukebox) ClearPlaylist() error {
	j.opMu.Lock()
	defer j.opMu.Unlock()

	j.mu.Lock()
	conn := j.conn
	if conn == nil {
		j.mu.Unlock()
		return ErrMPVNeverStarted
	}
	j.queueGen++
	gen := j.queueGen
	myPauseGen := j.pauseGen
	if err := j.clearPlaybackLocked(conn); err != nil {
		j.mu.Unlock()
		return err
	}
	j.mu.Unlock()

	if err := j.waitForPlaylist(conn, 0, -1, settleTimeout); err != nil {
		return err
	}

	j.mu.Lock()
	if j.queueGen == gen {
		j.queue = nil
	}
	pauseUnchanged := j.pauseGen == myPauseGen
	j.mu.Unlock()

	j.commitState(func(s *playerState) {
		s.playlistCount = 0
		s.playlistPos = -1
		if pauseUnchanged {
			s.paused = false
		}
		s.coreIdle = true
		s.path = ""
		s.timePos = 0
	})
	return nil
}

func (j *Jukebox) Pause() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	conn := j.conn
	if conn == nil {
		return ErrMPVNeverStarted
	}
	if err := conn.Set("pause", true); err != nil {
		return fmt.Errorf("pause: %w", err)
	}
	j.pauseGen++
	j.pauseIntent = true
	j.stateMu.Lock()
	j.state.paused = true
	j.stateMu.Unlock()
	return nil
}

func (j *Jukebox) Play() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	conn := j.conn
	if conn == nil {
		return ErrMPVNeverStarted
	}
	if err := conn.Set("pause", false); err != nil {
		return fmt.Errorf("play: %w", err)
	}
	j.pauseGen++
	j.pauseIntent = false
	j.stateMu.Lock()
	j.state.paused = false
	j.stateMu.Unlock()
	return nil
}

func (j *Jukebox) SetVolumePct(v int) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	conn := j.conn
	if conn == nil {
		return ErrMPVNeverStarted
	}
	if err := conn.Set("volume", v); err != nil {
		return fmt.Errorf("set volume: %w", err)
	}
	j.stateMu.Lock()
	j.state.volume = float64(v)
	j.stateMu.Unlock()
	return nil
}

func (j *Jukebox) GetVolumePct() (float64, error) {
	j.stateMu.RLock()
	defer j.stateMu.RUnlock()
	return j.state.volume, nil
}

type Status struct {
	CurrentIndex    int
	CurrentFilename string
	Length          int
	Playing         bool
	GainPct         int
	Position        int
}

func (j *Jukebox) GetStatus() (*Status, error) {
	j.mu.RLock()
	defer j.mu.RUnlock()
	if j.conn == nil {
		return nil, ErrMPVNeverStarted
	}

	j.stateMu.RLock()
	s := j.state
	j.stateMu.RUnlock()

	var status Status
	status.Length = len(j.queue)
	idx := s.playlistPos
	if idx < 0 || idx >= len(j.queue) {
		idx = -1
	}
	status.CurrentIndex = idx
	if idx >= 0 {
		status.CurrentFilename = j.queue[idx]
	}
	status.Playing = idx >= 0 && !s.paused && !s.coreIdle
	status.GainPct = int(s.volume)
	if s.timePos > 0 {
		status.Position = int(s.timePos)
	}
	return &status, nil
}

func (j *Jukebox) loadSnapshot() loadSnapshot {
	j.stateMu.RLock()
	defer j.stateMu.RUnlock()
	return loadSnapshot{
		fileLoadedSeq: j.state.fileLoadedSeq,
		endFileSeq:    j.state.endFileSeq,
	}
}

func (j *Jukebox) waitForPlaylist(conn ipcConn, length, pos int, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		count, countErr := getIntProperty(conn, "playlist-count")
		if countErr == nil && count == length {
			cur, curErr := getIntProperty(conn, "playlist-pos")
			if curErr == nil {
				if pos < 0 {
					if cur < 0 {
						return nil
					}
				} else if cur == pos {
					return nil
				}
			}
		}
		if time.Now().After(deadline) {
			return ErrMPVTimeout
		}
		time.Sleep(pollInterval)
	}
}

func playlistEntryID(conn ipcConn, i int) (int64, bool) {
	var id float64
	if err := getDecode(conn, &id, fmt.Sprintf("playlist/%d/id", i)); err != nil {
		return 0, false
	}
	return int64(id), true
}

func getIntProperty(conn ipcConn, property string) (int, error) {
	var v int
	err := getDecode(conn, &v, property)
	return v, err
}

func getBoolProperty(conn ipcConn, property string) (bool, error) {
	var v bool
	err := getDecode(conn, &v, property)
	return v, err
}

func getStringProperty(conn ipcConn, property string) (string, error) {
	var v string
	err := getDecode(conn, &v, property)
	return v, err
}

func getDecode(conn ipcConn, dest any, property string) error {
	raw, err := conn.Get(property)
	if err != nil {
		return fmt.Errorf("get property: %w", err)
	}
	data, err := json.Marshal(raw)
	if err != nil {
		return fmt.Errorf("encode: %w", err)
	}
	if err := json.Unmarshal(data, dest); err != nil {
		return fmt.Errorf("decode: %w", err)
	}
	return nil
}

func asFloat(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case float32:
		return float64(x), true
	case int:
		return float64(x), true
	case int64:
		return float64(x), true
	case json.Number:
		f, err := x.Float64()
		return f, err == nil
	default:
		return 0, false
	}
}

func asInt(v any) (int, bool) {
	f, ok := asFloat(v)
	if !ok {
		return 0, false
	}
	return int(f), true
}

func normalizeItem(item string) string {
	if strings.HasPrefix(strings.ToLower(item), "http") {
		return item
	}
	if abs, err := filepath.Abs(item); err == nil {
		return abs
	}
	return item
}

func samePath(a, b string) bool {
	if a == "" || b == "" {
		return a == b
	}
	if strings.HasPrefix(strings.ToLower(a), "http") || strings.HasPrefix(strings.ToLower(b), "http") {
		return a == b
	}
	aa, errA := filepath.Abs(a)
	bb, errB := filepath.Abs(b)
	if errA == nil && errB == nil {
		return aa == bb
	}
	return filepath.Clean(a) == filepath.Clean(b)
}

func writeItems(tmp *os.File, items []string) error {
	w := bufio.NewWriter(tmp)
	for _, item := range items {
		if _, err := fmt.Fprintln(w, item); err != nil {
			return err
		}
	}
	return w.Flush()
}

func waitUntil(timeout time.Duration, f func() bool) bool {
	quit := time.NewTicker(timeout)
	defer quit.Stop()
	check := time.NewTicker(100 * time.Millisecond)
	defer check.Stop()

	for {
		select {
		case <-quit.C:
			return false
		case <-check.C:
			if f() {
				return true
			}
		}
	}
}

func tmp() (*os.File, func(), error) {
	tmp, err := os.CreateTemp("", "")
	if err != nil {
		return nil, nil, fmt.Errorf("create temp file: %w", err)
	}
	cleanup := func() {
		os.Remove(tmp.Name())
		tmp.Close()
	}
	return tmp, cleanup, nil
}

var mpvVersionExpr = regexp.MustCompile(`mpv\sv?(\d+)\.(\d+)\.(\d+)`)

func parseMPVVersion(version string) (major, minor, patch int) {
	m := mpvVersionExpr.FindStringSubmatch(version)
	if len(m) != 4 {
		return
	}
	major, _ = strconv.Atoi(m[1])
	minor, _ = strconv.Atoi(m[2])
	patch, _ = strconv.Atoi(m[3])
	return
}
