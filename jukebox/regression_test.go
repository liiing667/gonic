package jukebox

import (
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func testTrack(tb testing.TB, name string) string {
	tb.Helper()
	wd, err := os.Getwd()
	require.NoError(tb, err)
	return filepath.Join(wd, "testdata", name)
}

// Re-confirming the entry that is already current with no offset must not
// change play/pause state or restart the track. A paused player stays paused
// and a playing player keeps playing.
func TestFakeSkipSameEntryNoOffsetKeepsPauseState(t *testing.T) {
	f := newFakeConn()
	j := newFakeJukebox(f)
	a := testTrack(t, "tr_0.mp3")
	require.NoError(t, j.SetPlaylist([]string{a}))

	require.NoError(t, j.Pause())
	st, _ := j.GetStatus()
	require.False(t, st.Playing)

	require.NoError(t, j.SkipToPlaylistIndex(0, 0))
	st, _ = j.GetStatus()
	require.False(t, st.Playing, "same entry, no offset must keep it paused")
	require.True(t, f.paused, "mpv must remain paused")

	require.NoError(t, j.Play())
	require.NoError(t, j.SkipToPlaylistIndex(0, 0))
	st, _ = j.GetStatus()
	require.True(t, st.Playing, "same entry, no offset must keep it playing")
	require.False(t, f.paused)
}

// A non-seekable source re-confirmed with no offset must not error and must
// preserve the user's paused state (no forced restart).
func TestFakeSkipSameNonSeekableNoOffset(t *testing.T) {
	f := newFakeConn()
	j := newFakeJukebox(f)
	a := testTrack(t, "tr_0.mp3")
	require.NoError(t, j.SetPlaylist([]string{a, "http://nonseekable.example/x"}))
	require.NoError(t, j.SkipToPlaylistIndex(1, 0))
	require.NoError(t, j.Pause())

	require.NoError(t, j.SkipToPlaylistIndex(1, 0))
	st, _ := j.GetStatus()
	require.False(t, st.Playing)
	require.True(t, f.paused)
}

// Replacing/reordering the queue while a duplicated path is playing must bind
// to the *exact occurrence* (by zero-based rank), keep that mpv entry's stable
// id, and retain its progress. This guards the playlist-move destination
// indexing and the duplicate rank logic.
func TestFakeReorderPreservesOccurrenceByRank(t *testing.T) {
	a := testTrack(t, "tr_0.mp3")
	b := testTrack(t, "tr_1.mp3")
	c := testTrack(t, "tr_2.mp3")
	d := testTrack(t, "tr_3.mp3")

	t.Run("first occurrence", func(t *testing.T) {
		f := newFakeConn()
		j := newFakeJukebox(f)
		require.NoError(t, j.SetPlaylist([]string{a, a, b}))
		require.NoError(t, j.SkipToPlaylistIndex(0, 1))
		require.NoError(t, j.Pause())
		keepID := f.entries[0].id

		require.NoError(t, j.SetPlaylist([]string{c, a, b, a}))
		got, _ := j.GetPlaylist()
		require.Equal(t, []string{c, a, b, a}, got)
		st, _ := j.GetStatus()
		require.Equal(t, a, st.CurrentFilename)
		require.Equal(t, 1, st.CurrentIndex, "rank 0 occurrence lands at its new index")
		require.GreaterOrEqual(t, st.Position, 1, "progress retained")
		require.Equal(t, keepID, f.entries[f.cur].id, "same mpv occurrence preserved")
	})

	t.Run("second occurrence", func(t *testing.T) {
		f := newFakeConn()
		j := newFakeJukebox(f)
		require.NoError(t, j.SetPlaylist([]string{a, b, a, c}))
		require.NoError(t, j.SkipToPlaylistIndex(2, 1)) // second 'a'
		require.NoError(t, j.Pause())
		keepID := f.entries[2].id

		require.NoError(t, j.SetPlaylist([]string{b, a, c, a}))
		st, _ := j.GetStatus()
		require.Equal(t, a, st.CurrentFilename)
		require.Equal(t, 3, st.CurrentIndex, "rank 1 occurrence maps to second match")
		require.Equal(t, keepID, f.entries[f.cur].id)
	})

	t.Run("all positions matrix", func(t *testing.T) {
		initial := []string{a, b, c, d}
		reordered := []string{d, c, b, a}
		for cur := 0; cur < len(initial); cur++ {
			f := newFakeConn()
			j := newFakeJukebox(f)
			require.NoError(t, j.SetPlaylist(initial))
			require.NoError(t, j.SkipToPlaylistIndex(cur, 0))
			keepID := f.entries[cur].id

			require.NoError(t, j.SetPlaylist(reordered))
			got, _ := j.GetPlaylist()
			require.Equal(t, reordered, got)
			wantPath := initial[cur]
			wantIdx := -1
			for i, p := range reordered {
				if p == wantPath {
					wantIdx = i
				}
			}
			st, _ := j.GetStatus()
			require.Equal(t, wantIdx, st.CurrentIndex, "cur=%d", cur)
			require.Equal(t, keepID, f.entries[f.cur].id, "cur=%d occurrence", cur)
		}
	})
}

// A 5000-entry queue (with heavy duplication) must be returned in full, in
// order, without the list query allocating anywhere near the 32 MiB budget.
func TestFakeLargeQueryIsCompleteAndBounded(t *testing.T) {
	f := newFakeConn()
	j := newFakeJukebox(f)
	tracks := []string{
		testTrack(t, "tr_0.mp3"),
		testTrack(t, "tr_1.mp3"),
		testTrack(t, "tr_2.mp3"),
		testTrack(t, "tr_3.mp3"),
		testTrack(t, "tr_4.mp3"),
		testTrack(t, "tr_5.mp3"),
		testTrack(t, "tr_6.mp3"),
	}
	items := make([]string, 5000)
	for i := range items {
		items[i] = tracks[i%len(tracks)]
	}
	require.NoError(t, j.SetPlaylist(items))

	var base, peak runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&base)
	peak = base
	for k := 0; k < 50; k++ {
		got, st, err := j.GetPlaylistAndStatus()
		require.NoError(t, err)
		require.Len(t, got, 5000, "no entries may be dropped")
		require.Equal(t, items, got, "order and duplicates preserved exactly")
		require.Equal(t, 5000, st.Length)
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		if ms.HeapAlloc > peak.HeapAlloc {
			peak = ms
		}
	}
	require.Less(t, peak.HeapAlloc-base.HeapAlloc, uint64(32<<20),
		"full-list queries must stay under the 32 MiB extra-RSS budget")
}

// Appending into an empty queue uses append-play and starts the first item.
// The authoritative snapshot (including path) must be published synchronously
// rather than depending on the asynchronous event stream being drained first.
func TestFakeAppendToEmptyPublishesPath(t *testing.T) {
	for k := 0; k < 30; k++ {
		f := newFakeConn()
		j := newFakeJukebox(f)
		a := testTrack(t, "tr_0.mp3")
		b := testTrack(t, "tr_1.mp3")
		require.NoError(t, j.AppendToPlaylist([]string{a, b}))

		st, err := j.GetStatus()
		require.NoError(t, err)
		require.Equal(t, 0, st.CurrentIndex)
		require.Equal(t, a, st.CurrentFilename)
		require.True(t, st.Playing)

		j.stateMu.RLock()
		gotPath := j.state.path
		gotPos := j.state.playlistPos
		j.stateMu.RUnlock()
		require.Equal(t, a, gotPath, "iteration %d: path must be set authoritatively", k)
		require.Equal(t, 0, gotPos)
		require.Equal(t, a, f.path())
	}
}

// Appending to a non-empty queue must not move the currently playing entry.
func TestFakeAppendKeepsCurrentEntry(t *testing.T) {
	f := newFakeConn()
	j := newFakeJukebox(f)
	a := testTrack(t, "tr_0.mp3")
	b := testTrack(t, "tr_1.mp3")
	c := testTrack(t, "tr_2.mp3")
	require.NoError(t, j.SetPlaylist([]string{a}))
	require.NoError(t, j.AppendToPlaylist([]string{b, c}))
	got, st, err := j.GetPlaylistAndStatus()
	require.NoError(t, err)
	require.Equal(t, []string{a, b, c}, got)
	require.Equal(t, 0, st.CurrentIndex)
	require.Equal(t, a, st.CurrentFilename)
}

// Clearing and removing entries must leave a fully consistent snapshot (no
// stale path/position) and the player must be reusable afterwards.
func TestFakeClearAndRemoveStayConsistent(t *testing.T) {
	f := newFakeConn()
	j := newFakeJukebox(f)
	a := testTrack(t, "tr_0.mp3")
	b := testTrack(t, "tr_1.mp3")
	c := testTrack(t, "tr_2.mp3")
	require.NoError(t, j.SetPlaylist([]string{a, b, c}))

	require.NoError(t, j.RemovePlaylistIndex(1))
	got, st, err := j.GetPlaylistAndStatus()
	require.NoError(t, err)
	require.Equal(t, []string{a, c}, got)
	require.Equal(t, 2, st.Length)

	require.NoError(t, j.ClearPlaylist())
	got, st, err = j.GetPlaylistAndStatus()
	require.NoError(t, err)
	require.Empty(t, got)
	require.Equal(t, -1, st.CurrentIndex)
	require.False(t, st.Playing)
	j.stateMu.RLock()
	require.Equal(t, "", j.state.path)
	require.Equal(t, 0.0, j.state.timePos)
	j.stateMu.RUnlock()

	require.NoError(t, j.SetPlaylist([]string{a}))
	st2, err := j.GetStatus()
	require.NoError(t, err)
	require.Equal(t, 0, st2.CurrentIndex)
}

// When the playing occurrence's rank no longer exists in the replacement list
// (fewer duplicates), it must clamp to the last available match rather than
// fail or bind the wrong entry. When the path is absent entirely, playback
// restarts from the first entry.
func TestFakeReorderRankClampAndFallback(t *testing.T) {
	a := testTrack(t, "tr_0.mp3")
	b := testTrack(t, "tr_1.mp3")
	c := testTrack(t, "tr_2.mp3")

	t.Run("rank clamps to last match", func(t *testing.T) {
		f := newFakeConn()
		j := newFakeJukebox(f)
		// three 'a' copies; play the third one (rank 2)
		require.NoError(t, j.SetPlaylist([]string{a, a, a}))
		require.NoError(t, j.SkipToPlaylistIndex(2, 0))
		keepPath := a
		// replacement only has one 'a' -> rank 2 clamps to the single match
		require.NoError(t, j.SetPlaylist([]string{b, c, a}))
		st, _ := j.GetStatus()
		require.Equal(t, keepPath, st.CurrentFilename)
		require.Equal(t, 2, st.CurrentIndex, "clamped to the only/last match")
	})

	t.Run("path absent restarts from first", func(t *testing.T) {
		f := newFakeConn()
		j := newFakeJukebox(f)
		require.NoError(t, j.SetPlaylist([]string{a, b}))
		require.NoError(t, j.SkipToPlaylistIndex(1, 0))
		// replacement has neither a nor b
		require.NoError(t, j.SetPlaylist([]string{c}))
		got, st, err := j.GetPlaylistAndStatus()
		require.NoError(t, err)
		require.Equal(t, []string{c}, got)
		require.Equal(t, 0, st.CurrentIndex)
		require.Equal(t, c, st.CurrentFilename)
	})

	t.Run("set empty clears playback", func(t *testing.T) {
		f := newFakeConn()
		j := newFakeJukebox(f)
		require.NoError(t, j.SetPlaylist([]string{a, b}))
		require.NoError(t, j.SetPlaylist(nil))
		got, st, err := j.GetPlaylistAndStatus()
		require.NoError(t, err)
		require.Empty(t, got)
		require.Equal(t, -1, st.CurrentIndex)
	})
}

// Pin the fake's playlist-move semantics to real mpv: the moved entry ends up
// exactly at the destination index given (an index in the resulting list).
func TestFakePlaylistMoveFinalIndex(t *testing.T) {
	f := newFakeConn()
	f.entries = []fakeEntry{
		{id: 1, path: "p1"},
		{id: 2, path: "p2"},
		{id: 3, path: "p3"},
		{id: 4, path: "p4"},
	}
	f.cur = 0

	// move index 0 to final index 2 -> [p2, p3, p1, p4]
	_, err := f.Call("playlist-move", 0, 2)
	require.NoError(t, err)
	require.Equal(t, []string{"p2", "p3", "p1", "p4"}, pathsOf(f.entries))
	// current entry (id 1) follows to its new index
	require.Equal(t, 2, f.cur)

	// move index 3 to final index 0 -> [p4, p2, p3, p1]
	_, err = f.Call("playlist-move", 3, 0)
	require.NoError(t, err)
	require.Equal(t, []string{"p4", "p2", "p3", "p1"}, pathsOf(f.entries))
}

func pathsOf(entries []fakeEntry) []string {
	out := make([]string, len(entries))
	for i, e := range entries {
		out[i] = e.path
	}
	return out
}

// Pause/play stay responsive while a skip is blocked on a slow source, and
// concurrent readers always observe a self-consistent snapshot.
func TestFakePauseResponsiveAndConsistentReads(t *testing.T) {
	f := newFakeConn()
	j := newFakeJukebox(f)
	a := testTrack(t, "tr_0.mp3")
	slow := "http://slow.example/stream"
	require.NoError(t, j.SetPlaylist([]string{a, slow}))

	done := make(chan error, 1)
	go func() { done <- j.SkipToPlaylistIndex(1, 0) }()
	time.Sleep(150 * time.Millisecond)

	start := time.Now()
	require.NoError(t, j.Pause())
	require.Less(t, time.Since(start), 500*time.Millisecond)
	st, _ := j.GetStatus()
	require.False(t, st.Playing)

	start = time.Now()
	require.NoError(t, j.Play())
	require.Less(t, time.Since(start), 500*time.Millisecond)
	<-done

	// Snapshot consistency under churn: length always matches the returned list
	// and current filename always resolves inside that list.
	b := testTrack(t, "tr_1.mp3")
	c := testTrack(t, "tr_2.mp3")
	var wg sync.WaitGroup
	for term := 0; term < 4; term++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for k := 0; k < 50; k++ {
				list, st, err := j.GetPlaylistAndStatus()
				if err != nil {
					t.Errorf("get: %v", err)
					return
				}
				if len(list) != st.Length {
					t.Errorf("length mismatch: %d vs %d", len(list), st.Length)
					return
				}
				if st.CurrentIndex >= 0 && st.CurrentIndex < len(list) &&
					st.CurrentFilename != list[st.CurrentIndex] {
					t.Errorf("current filename does not match queue entry")
					return
				}
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for k := 0; k < 25; k++ {
			_ = j.SetPlaylist([]string{a, b, a, c, b})
			_ = j.AppendToPlaylist([]string{c, a})
			_ = j.RemovePlaylistIndex(0)
		}
	}()
	wg.Wait()
}
