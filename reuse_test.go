package garden

import (
	"errors"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

// Run the actual background catch-up synchronously to observe the two files
// without timing assumptions. Keep the owner and reader on separate Nodes.
func repeatedReader(t *testing.T, size int, reuse bool) (*Node, *Node, Ref) {
	return readerWithSignals(t, size, reuse, nil, nil)
}

func readerWithSignals(t *testing.T, size int, reuse bool, stop <-chan struct{}, pause <-chan bool) (*Node, *Node, Ref) {
	t.Helper()
	mem := newStore(t)
	limits := func(l *Limits) {
		l.EntityBytes = int64(size+4) << 20
		l.CacheBytes = 4 * l.EntityBytes
		l.Recoveries = 1
		l.CommitTimeout = 15 * time.Second
		l.IdleTimeout = time.Hour // keep the resident live past the staging TTL
	}
	writer := testNode(t, mem, "writer", limits)
	cfg := writer.cfg
	cfg.NodeID, cfg.CacheDir = "reader", t.TempDir()
	cfg.CatchUpCopyStop, cfg.CatchUpCopyPause = stop, pause
	if reuse {
		cfg.CatchUpCopyMinBytes = 1
	}
	reader, err := open(bg, cfg, mem)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { reader.Close(bg) })
	ref := paddedRef(t, writer, size)
	if readAll(t, reader, ref)["n"] != "0" {
		t.Fatal("initial value")
	}
	return writer, reader, ref
}

func advanceReader(t *testing.T, writer, reader *Node, ref Ref, seq int) string {
	t.Helper()
	v := fmt.Sprint(seq)
	if _, err := writer.Update(bg, ref, newReq(t, v, 1), put("n", v)); err != nil {
		t.Fatal(err)
	}
	e, err := reader.enter(bg, ref.Key, nil, nil, true)
	if err != nil {
		t.Fatal(err)
	}
	if err = reader.syncFollower(bg, e, ref); err != nil {
		reader.leave(e)
		t.Fatal(err)
	}
	path := e.db.Path()
	reader.leave(e)
	if got := readAll(t, reader, ref)["n"]; got != v {
		t.Fatalf("got %s, want %s", got, v)
	}
	return path
}

func TestRepeatedFollowerReuse(t *testing.T) {
	writer, reader, ref := repeatedReader(t, 2, true)
	e, err := reader.enter(bg, ref.Key, nil, nil, true)
	if err != nil {
		t.Fatal(err)
	}
	initial := e.db.Path()
	reader.leave(e)
	before, err := os.Stat(initial)
	if err != nil {
		t.Fatal(err)
	}
	second := advanceReader(t, writer, reader, ref, 1)
	if second == initial {
		t.Fatal("mutated the reader in place")
	}
	third := advanceReader(t, writer, reader, ref, 2)
	if st := reader.Stats(); st.ReusedCatchUps != 1 || st.CatchUpCopyBytes != before.Size() || st.CacheBytes < 2*before.Size() {
		t.Fatalf("reused %d, copy %d, cache %d", st.ReusedCatchUps, st.CatchUpCopyBytes, st.CacheBytes)
	}
	after, err := os.Stat(third)
	if err != nil || !os.SameFile(before, after) {
		t.Fatalf("expected the original image as stage, got %s after %s: %v", third, initial, err)
	}
	if _, err = os.Stat(second + ".warm.json"); !os.IsNotExist(err) {
		t.Fatalf("retired image kept its crash hint: %v", err)
	}
}

func TestSparseSuffixFollowerReuse(t *testing.T) {
	// Sealed publication keeps each update as a separate link.
	store := newStore(t)
	writer, err := keyedNode(t, store, "writer", make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	cfg := writer.cfg
	cfg.NodeID, cfg.CacheDir, cfg.CatchUpCopyMinBytes = "reader", t.TempDir(), 1
	n, err := open(bg, cfg, store)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { n.Close(bg) })
	ref := paddedRef(t, writer, 2)
	if got := readAll(t, n, ref)["n"]; got != "0" {
		t.Fatalf("initial value %q", got)
	}
	e, err := n.enter(bg, ref.Key, nil, nil, true)
	if err != nil {
		t.Fatal(err)
	}
	initial := e.db.Path()
	pages := e.h.PageCount
	size, need := e.db.Bytes(), n.activationBytes(e.h)
	for _, tc := range []struct {
		need   int64
		frames []uint32
	}{
		{need + int64(pages/16+1)*4096, []uint32{pages/16 + 1}}, // combined frames and retired tail
		{need - 4096, []uint32{1}},                              // invalid peak
		{need + 1, []uint32{1}},                                 // partial page
		{need + 4096, []uint32{1, 1}},                           // intermediate image is larger
		{need, []uint32{pages/32 + 1, pages/32 + 1}},            // combined replay exceeds budget
		{need, []uint32{pages/8 + 1}},
		{need, nil},
	} {
		if n.mirrorRoom(e, size, tc.need, tc.frames) {
			n.leave(e)
			t.Fatalf("retaining unexpected stage, need=%d frames=%v", tc.need, tc.frames)
		}
	}
	n.leave(e)
	for burst := range 2 {
		seq := 2*burst + 1
		value := fmt.Sprint(seq)
		if _, err := writer.Update(bg, ref, newReq(t, value, 1), put("n", value)); err != nil {
			t.Fatal(err)
		}
		path := advanceReader(t, writer, n, ref, seq+1)
		if (path == initial) != (burst == 1) {
			t.Fatalf("unexpected stage path after batch %d: %s", seq, path)
		}
		if st := n.Stats(); st.CatchUpCopyBytes == 0 || st.ReusedCatchUps != uint64(burst) {
			t.Fatalf("batch %d: copy=%d reused=%d", seq, st.CatchUpCopyBytes, st.ReusedCatchUps)
		}
	}
}

// The publisher may have a larger per-entity allowance. A failed
// catch-up must not lose track of a live, still-open resident file.
func TestFollowerAboveLocalLimit(t *testing.T) {
	w, n, ref := repeatedReader(t, 2, true)
	e, err := n.enter(bg, ref.Key, nil, nil, true)
	if err != nil {
		t.Fatal(err)
	}
	defer n.leave(e)
	prior := e.db
	before := e.bytes.Load()
	n.cfg.Limits.EntityBytes = int64(e.h.PageCount) * 4096
	if _, err := w.Update(bg, ref, newReq(t, "grow", 1), func(tx *Tx) ([]byte, error) {
		_, err := tx.Exec(bg, "INSERT INTO padding VALUES(zeroblob(131072))")
		return nil, err
	}); err != nil {
		t.Fatal(err)
	}
	err = n.syncFollower(bg, e, ref)
	if err == nil || e.db != prior || e.bytes.Load() != before {
		t.Fatalf("limit failure: %v, resident retained=%t, bytes=%d want %d", err, e.db == prior, e.bytes.Load(), before)
	}
	n.cfg.Limits.EntityBytes = 6 << 20
	if err := n.syncFollower(bg, e, ref); err != nil || e.db.Published().PageCount*4096 <= uint32(before) {
		t.Fatalf("follow after restoring the budget: %v", err)
	}
}

func TestReuseDropsAndRevalidates(t *testing.T) {
	for _, tc := range []string{"off", "minimum", "discard", "other activation", "changed", "timestamp", "replaced", "evict", "tight", "sidecar", "close"} {
		t.Run(tc, func(t *testing.T) {
			owner, n, ref := repeatedReader(t, 2, tc != "off")
			if tc == "minimum" {
				n.cfg.CatchUpCopyMinBytes = 8 << 20
			}
			pin, err := n.enter(bg, ref.Key, nil, nil, true)
			if err != nil {
				t.Fatal(err)
			}
			old := pin.db.Path()
			n.leave(pin)
			current := advanceReader(t, owner, n, ref, 1)
			n.mu.Lock()
			slot := n.spare
			assigned := n.reserved
			n.mu.Unlock()
			if tc == "off" || tc == "minimum" {
				if slot != nil || assigned != 0 {
					t.Fatal("extra storage without opt-in")
				}
				return
			}
			if slot == nil {
				t.Fatal("no secondary image")
			}
			if old == current || assigned != slot.stage.Info.Size() || n.Stats().CacheBytes < 2*assigned {
				t.Fatalf("unaccounted storage: %d bytes", assigned)
			}
			switch tc {
			case "discard":
				n.stopCatchUpCopy()
				n.stopCatchUpCopy()
			case "other activation":
				n.trimCache(nil, n.cfg.Limits.CacheBytes-n.Stats().CacheBytes+1)
			case "replaced":
				if err := os.Rename(old, old+".moved"); err != nil {
					t.Skipf("cannot move an open file: %v", err)
				}
				if err := os.WriteFile(old, []byte("replacement"), 0600); err != nil {
					t.Fatal(err)
				}
				if advanceReader(t, owner, n, ref, 2) == old {
					t.Fatal("accepted replacement file")
				}
				n.stopCatchUpCopy()
			case "changed", "timestamp":
				f, err := os.OpenFile(old, os.O_RDWR, 0)
				if err != nil {
					t.Fatal(err)
				}
				if _, err = f.WriteAt([]byte{77, 78}, 1<<20); err != nil {
					t.Fatal(err)
				}
				f.Close()
				stamp := time.Unix(100, 0)
				if tc == "timestamp" {
					if runtime.GOOS != "linux" {
						t.Skip("change time test on Linux")
					}
					stamp = slot.stage.Info.ModTime()
				}
				if err = os.Chtimes(old, stamp, stamp); err != nil {
					t.Fatal(err)
				}
				if advanceReader(t, owner, n, ref, 2) == old {
					t.Fatal("reused a modified copy")
				}
				n.stopCatchUpCopy()
			case "evict":
				// Pin the entity independently so leave cannot forget it.
				pin, err = n.entity(ref.Key)
				if err != nil {
					t.Fatal(err)
				}
				defer n.drop(pin)
				if err := n.Evict(bg, ref); err != nil {
					t.Fatal(err)
				}
			case "tight":
				n.mu.Lock()
				n.cfg.Limits.CacheBytes = slot.live.Bytes() + 1<<19
				n.mu.Unlock()
				if advanceReader(t, owner, n, ref, 2) != current {
					t.Fatal("tight cache missed the in-place fallback")
				}
			case "sidecar":
				// A mirror has no SQLite connection and cannot have a journal.
				if err := os.WriteFile(old+"-wal", []byte("not empty"), 0600); err != nil {
					t.Fatal(err)
				}
				if advanceReader(t, owner, n, ref, 2) == old {
					t.Fatal("admitted a file with a journal")
				}
				n.stopCatchUpCopy()
			case "close":
				if err := n.Close(bg); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := os.Stat(old); !os.IsNotExist(err) {
				t.Fatalf("copy remains: %v", err)
			}
			n.mu.Lock()
			leak := n.spare != nil || n.reserved != 0
			n.mu.Unlock()
			if leak {
				t.Fatal("reservation leak")
			}
			if tc != "close" && tc != "tight" && readAll(t, n, ref)["n"] == "" {
				t.Fatal("lost published data")
			}
		})
	}
}

// Hold a real snapshot across the second staged update. Reuse must
// neither overwrite it nor promote the new image before the reader drains.
func TestReuseDrainsReaders(t *testing.T) {
	owner, n, ref := repeatedReader(t, 2, true)
	advanceReader(t, owner, n, ref, 1)
	pin, err := n.entity(ref.Key)
	if err != nil {
		t.Fatal(err)
	}
	defer n.drop(pin)
	entered, release := make(chan struct{}), make(chan struct{})
	result := make(chan error, 1)
	go func() {
		_, err := n.ReadStale(bg, ref, 1, time.Hour, func(v *View) ([]byte, error) {
			close(entered)
			<-release
			var got string
			if err := v.QueryRow(bg, "SELECT v FROM kv WHERE k='n'", nil, &got); err != nil {
				return nil, err
			}
			if got != "1" {
				return nil, fmt.Errorf("read %q while pinned, want 1", got)
			}
			return nil, nil
		})
		result <- err
	}()
	select {
	case <-entered:
	case err := <-result:
		t.Fatalf("snapshot: %v", err)
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("reader failed to enter")
	}
	if _, err := owner.Update(bg, ref, newReq(t, "two", 1), put("n", "2")); err != nil {
		close(release)
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		e, err := n.enter(bg, ref.Key, nil, nil, true)
		if err == nil {
			err = n.syncFollower(bg, e, ref)
			n.leave(e)
		}
		done <- err
	}()
	if !waitForSwapWriter(&pin.rw) {
		close(release)
		t.Fatal("did not stage update while reader active")
	}
	// A handoff request concurrent with the swap must cancel retention.
	n.stopCatchUpCopy()
	close(release)
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if got := n.Stats().ReusedCatchUps; got != 1 {
		t.Fatalf("expected second update to reuse the spare, got %d", got)
	}
	if got := readAll(t, n, ref)["n"]; got != "2" {
		t.Fatalf("got %q after swap", got)
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.spare != nil || n.reserved != 0 {
		t.Fatal("spare reappeared during handoff")
	}
}

// Between follower checks an owner can grow the file and shrink it again.
// Space for the final file alone must not trigger a staged apply.
func TestReuseReservesPeak(t *testing.T) {
	w, n, ref := repeatedReader(t, 2, true)
	current := advanceReader(t, w, n, ref, 1)
	base := n.Stats().CacheBytes
	n.cfg.Limits.CacheBytes = base + (1 << 20) + (16 << 10)
	payload := make([]byte, 524288)
	rand.New(rand.NewSource(42)).Read(payload) // force an object beyond the inline tail
	for i, q := range []string{"INSERT INTO padding(rowid,value) VALUES(100,?)", "DELETE FROM padding WHERE rowid=100"} {
		if _, err := w.Update(bg, ref, newReq(t, fmt.Sprint("change", i), 1), func(tx *Tx) ([]byte, error) {
			var args []any
			if i == 0 {
				args = []any{payload}
			}
			_, err := tx.Exec(bg, q, args...)
			return nil, err
		}); err != nil {
			t.Fatal(err)
		}
	}
	// The final image would still fit. Pin the rest of the cache so
	// neither a copy nor even in-place growth is safe.
	available := n.cfg.Limits.CacheBytes
	n.cfg.Limits.CacheBytes = base - n.Stats().CatchUpCopyBytes + (16 << 10)
	e, err := n.enter(bg, ref.Key, nil, nil, true)
	if err != nil {
		t.Fatal(err)
	}
	err = n.syncFollower(bg, e, ref)
	st := n.Stats()
	same := e.db != nil && e.db.Path() == current
	n.leave(e)
	if ce, ok := errors.AsType[*Error](err); !ok || ce.Code != CodeCapacity || !same || st.CacheBytes > n.cfg.Limits.CacheBytes || st.StagingBytes != 0 {
		t.Fatalf("in-place growth should fail before touching resident: %v, resident=%v, %+v", err, same, st)
	}
	n.cfg.Limits.CacheBytes = available
	if got := advanceReader(t, w, n, ref, 2); got != current {
		t.Fatal("staged a suffix without space for the intermediate image")
	}
	if st := n.Stats(); st.CatchUpCopyBytes != 0 || st.ReusedCatchUps != 0 || st.CacheBytes >= base {
		t.Fatalf("unreleased storage %+v", st)
	}
}

func TestReuseFailedCleanupStaysCharged(t *testing.T) {
	stop := make(chan struct{})
	w, n, ref := readerWithSignals(t, 2, true, stop, nil)
	advanceReader(t, w, n, ref, 1)
	slot := n.spare
	if slot == nil {
		t.Fatal("no mirror")
	}
	path := n.dir + string(os.PathSeparator) + slot.stage.Info.Name()
	// Replace the path with a non-empty directory, so unlink fails even
	// when the process has permission to remove any regular file.
	if err := os.Rename(path, path+".moved"); err != nil {
		t.Skip(err)
	}
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path+"/block", nil, 0600); err != nil {
		t.Fatal(err)
	}
	close(stop)
	end := time.Now().Add(2 * time.Second)
	for {
		n.mu.Lock()
		stopped := n.copyStopped
		n.mu.Unlock()
		if stopped {
			break
		}
		if time.Now().After(end) {
			t.Fatal("stop not consumed")
		}
		time.Sleep(time.Millisecond)
	}
	if n.Stats().CatchUpCopyBytes != slot.stage.Info.Size() {
		t.Fatal("credited unreleased disk space")
	}
	for _, p := range []string{path + "/block", path, path + ".moved"} {
		if err := os.Remove(p); err != nil {
			t.Fatal(err)
		}
	}
	for n.Stats().CatchUpCopyBytes != 0 {
		if time.Now().After(end) {
			t.Fatal("cleanup not retried")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestReusePause(t *testing.T) {
	stop := make(chan struct{})
	pause := make(chan bool)
	w, r, ref := readerWithSignals(t, 2, true, stop, pause)
	// Returning from the second send implies the first sweep finished.
	set := func(value bool) {
		t.Helper()
		for range 2 {
			select {
			case pause <- value:
			case <-time.After(5 * time.Second):
				t.Fatal("no pause receiver")
			}
		}
	}
	check := func(want bool, reused uint64) {
		t.Helper()
		s := r.Stats()
		if (s.CatchUpCopyBytes > 0) != want || s.ReusedCatchUps != reused {
			t.Fatalf("retained %d bytes, reused %d", s.CatchUpCopyBytes, s.ReusedCatchUps)
		}
	}
	advanceReader(t, w, r, ref, 1)
	check(true, 0)
	set(true)
	check(false, 0)
	advanceReader(t, w, r, ref, 2)
	check(false, 0)
	set(false)
	advanceReader(t, w, r, ref, 3)
	check(true, 0)
	advanceReader(t, w, r, ref, 4)
	check(true, 1)
	close(stop)
	end := time.Now().Add(5 * time.Second)
	for r.Stats().CatchUpCopyBytes > 0 {
		if time.Now().After(end) {
			t.Fatal("stop not consumed")
		}
		time.Sleep(time.Millisecond)
	}
	set(false)
	close(pause)
	advanceReader(t, w, r, ref, 5)
	check(false, 1)
}

func TestReusePauseClosed(t *testing.T) {
	pause := make(chan bool)
	w, r, ref := readerWithSignals(t, 2, true, nil, pause)
	advanceReader(t, w, r, ref, 1)
	select {
	case pause <- true:
	case <-time.After(5 * time.Second):
		t.Fatal("no pause receiver")
	}
	close(pause)
	end := time.Now().Add(5 * time.Second)
	for r.Stats().CatchUpCopyBytes > 0 {
		if time.Now().After(end) {
			t.Fatal("pause not consumed")
		}
		time.Sleep(time.Millisecond)
	}
	advanceReader(t, w, r, ref, 2)
	if s := r.Stats(); s.CatchUpCopyBytes != 0 || s.ReusedCatchUps != 0 {
		t.Fatalf("resumed after channel closed: %+v", s)
	}
}

func TestReuseStop(t *testing.T) {
	stop := make(chan struct{})
	w, r, ref := readerWithSignals(t, 2, true, stop, nil)
	advanceReader(t, w, r, ref, 1)
	if r.Stats().CatchUpCopyBytes == 0 {
		t.Fatal("no mirror")
	}
	close(stop)
	end := time.Now().Add(2 * time.Second)
	for r.Stats().CatchUpCopyBytes != 0 {
		if time.Now().After(end) {
			t.Fatal("copy still held")
		}
		time.Sleep(time.Millisecond)
	}
	advanceReader(t, w, r, ref, 2)
	if st := r.Stats(); st.CatchUpCopyBytes != 0 || st.ReusedCatchUps != 0 {
		t.Fatalf("mirror enabled after stop: %+v", st)
	}
}

func TestCopyRetention(t *testing.T) {
	w, n, ref := repeatedReader(t, 2, true)
	cfg := n.cfg
	if cfg.CatchUpCopyIdleTimeout != 3*time.Minute {
		t.Fatal("unexpected default retention")
	}
	cfg.CatchUpCopyIdleTimeout = -time.Second
	if _, err := cfg.validate(); err == nil {
		t.Fatal("negative retention accepted")
	}
	n.cfg.CatchUpCopyIdleTimeout = 20 * time.Minute
	start := time.Now()
	advanceReader(t, w, n, ref, 1)
	n.sweepIdle(start.Add(10 * time.Minute))
	if n.Stats().CatchUpCopyBytes == 0 {
		t.Fatal("dropped copy before configured timeout")
	}
	n.sweepIdle(time.Now().Add(20 * time.Minute))
	if n.Stats().CatchUpCopyBytes != 0 {
		t.Fatal("expired copy still charged")
	}
}

func TestReuseIdle(t *testing.T) {
	w, r, ref := repeatedReader(t, 2, true)
	advanceReader(t, w, r, ref, 1)
	r.mu.Lock()
	deadline := r.spare.until
	r.mu.Unlock()
	r.sweepIdle(deadline.Add(-time.Millisecond))
	if r.Stats().CatchUpCopyBytes == 0 {
		t.Fatal("dropped active spare")
	}
	r.sweepIdle(deadline)
	if r.Stats().CatchUpCopyBytes != 0 || readAll(t, r, ref)["n"] != "1" {
		t.Fatal("idle cleanup affected the live image")
	}
}

// A failed discard after the spare transfers to a staged apply must not
// free the reservation. Test with an undeletable SQLite side file.
func TestReuseChargedAfterTransfer(t *testing.T) {
	w, n, ref := repeatedReader(t, 2, true)
	advanceReader(t, w, n, ref, 1)
	slot := n.spare
	if slot == nil {
		t.Fatal("no mirror")
	}
	size := slot.stage.Info.Size()
	need := size + 1<<20
	live := n.Stats().CacheBytes - size
	stage, ok := n.reserveHeadroom(slot.live, need)
	if !ok || stage != slot.stage {
		t.Fatal("spare not consumed")
	}
	wal := n.dir + string(os.PathSeparator) + stage.Info.Name() + "-wal"
	if err := os.Mkdir(wal, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(wal+"/block", nil, 0600); err != nil {
		t.Fatal(err)
	}
	n.releaseHeadroom(need, stage.Discard())
	for range 2 {
		if st := n.Stats(); st.CacheBytes != live+need || st.CatchUpCopyBytes != 0 {
			t.Fatalf("uncredited storage lost %+v", st)
		}
		n.sweepIdle(time.Now())
	}
	if err := os.Remove(wal + "/block"); err != nil {
		t.Fatal(err)
	}
	n.sweepIdle(time.Now())
	if got := n.Stats().CacheBytes; got != live {
		t.Fatalf("storage %d, want %d", got, live)
	}
	if _, err := os.Stat(wal); !os.IsNotExist(err) {
		t.Fatalf("residual path %v", err)
	}
	advanceReader(t, w, n, ref, 2)
}

// A multi-link suffix can exceed remaining spool room even when its
// final image fits. The streamed fallback needs the same growth guard.
func TestReuseStreamPeak(t *testing.T) {
	w, n, ref := repeatedReader(t, 2, false)
	advanceReader(t, w, n, ref, 1)
	base := n.Stats().CacheBytes
	n.cfg.Limits.CacheBytes = base + (1 << 20) + (32 << 10)
	payload := make([]byte, 1536<<10)
	rand.New(rand.NewSource(19)).Read(payload)
	for i, q := range []string{"INSERT INTO padding(rowid,value) VALUES(100,?),(101,?),(102,?)", "DELETE FROM padding WHERE rowid>=100"} {
		if _, err := w.Update(bg, ref, newReq(t, fmt.Sprint("change", i), 1), func(tx *Tx) ([]byte, error) {
			var args []any
			if i == 0 {
				args = []any{payload[:512<<10], payload[512<<10 : 1024<<10], payload[1024<<10:]}
			}
			_, err := tx.Exec(bg, q, args...)
			return nil, err
		}); err != nil {
			t.Fatal(err)
		}
	}
	e, err := n.enter(bg, ref.Key, nil, nil, true)
	if err != nil {
		t.Fatal(err)
	}
	err = n.syncFollower(bg, e, ref)
	n.leave(e)
	if ce, ok := errors.AsType[*Error](err); !ok || ce.Code != CodeCapacity {
		t.Fatalf("expected rejection before intermediate image: %v", err)
	}
	if st := n.Stats(); st.CacheBytes > base || st.StagingBytes != 0 {
		t.Fatalf("storage still charged %+v", st)
	}
	n.cfg.Limits.CacheBytes = 16 << 20
	advanceReader(t, w, n, ref, 2)
}

func paddedRef(t *testing.T, writer *Node, size int) Ref {
	t.Helper()
	ref, _, err := writer.Create(bg, "repeated", newReq(t, "start", 1), func(tx *Tx) ([]byte, error) {
		if _, err := createKV(tx); err != nil {
			return nil, err
		}
		if _, err := tx.Exec(bg, "CREATE TABLE padding(value BLOB)"); err != nil {
			return nil, err
		}
		for range size * 8 {
			if _, err := tx.Exec(bg, "INSERT INTO padding VALUES(zeroblob(131072))"); err != nil {
				return nil, err
			}
		}
		return put("n", "0")(tx)
	})
	if err != nil {
		t.Fatal(err)
	}
	return ref
}

// Abrupt exit after the second swap must recover only the valid live
// sidecar. A deliberately broken staging image must never be salvaged.
func TestMirrorCrash(t *testing.T) {
	dir := os.Getenv("GARDEN_TEST_MIRROR_CRASH_DIR")
	child := dir != ""
	if !child {
		dir = t.TempDir()
		exe, err := os.Executable()
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(t.Context(), exe, "-test.run=^TestMirrorCrash$")
		cmd.Env = append(os.Environ(), "GARDEN_TEST_MIRROR_CRASH_DIR="+dir)
		out, err := cmd.CombinedOutput()
		if exit, ok := err.(*exec.ExitError); !ok || exit.ExitCode() != 46 {
			t.Fatalf("%v %s", err, out)
		}
	}
	open := func(id string) *Node {
		n, err := Open(bg, Config{LocalDir: filepath.Join(dir, "store"), Prefix: "stage", NodeID: id, CacheDir: filepath.Join(dir, id), Key: testKey(), Limits: Limits{EntityBytes: 8 << 20, CacheBytes: 32 << 20, Recoveries: 1}, CatchUpCopyMinBytes: 1})
		if err != nil {
			t.Fatal(err)
		}
		return n
	}
	if child {
		w, r := open("writer"), open("reader")
		ref := paddedRef(t, w, 2)
		if readAll(t, r, ref)["n"] != "0" {
			t.Fatal("initial")
		}
		advanceReader(t, w, r, ref, 1)
		advanceReader(t, w, r, ref, 2)
		if r.Stats().ReusedCatchUps != 1 || r.spare == nil {
			t.Fatal("expected second staging generation")
		}
		path := filepath.Join(r.dir, r.spare.stage.Info.Name())
		if _, err := os.Stat(path + ".warm.json"); !os.IsNotExist(err) {
			t.Fatal("mirror has a sidecar")
		}
		if err := os.Truncate(path, 4096); err != nil {
			t.Fatal(err)
		}
		os.Exit(46)
	}
	r := open("reader")
	defer r.Close(bg)
	route, err := r.Resolve(bg, "repeated")
	if err != nil {
		t.Fatal(err)
	}
	if got := readAll(t, r, route.Ref)["n"]; got != "2" {
		t.Fatalf("after crash %q", got)
	}
	if st := r.Stats(); st.WarmHits != 1 || st.ActivationBytes != 0 || st.CatchUpCopyBytes != 0 || st.ReusedCatchUps != 0 {
		t.Fatalf("not recovered %#v", st)
	}
}

// A real store can take wall-clock time to serve a replacement. Poll only
// the gate state, under its lock, while the caller pins the prior reader.
func waitForSwapWriter(g *rwGate) bool {
	deadline := time.Now().Add(5 * time.Second)
	for {
		g.mu.Lock()
		waiting := g.wWait > 0
		g.mu.Unlock()
		if waiting || time.Now().After(deadline) {
			return waiting
		}
		time.Sleep(time.Millisecond)
	}
}

func TestReuseSmallTruncation(t *testing.T) {
	for _, tc := range []struct {
		name         string
		rows         int
		reuse, block bool
	}{{"small", 1, true, false}, {"large", 12, false, false}, {"cleanup", 1, false, true}} {
		t.Run(tc.name, func(t *testing.T) {
			w, n, ref := repeatedReader(t, 4, true)
			retired := advanceReader(t, w, n, ref, 1)
			initial := n.Stats()
			if initial.CatchUpCopyBytes == 0 {
				t.Fatal("missing initial stage")
			}
			// A non-empty directory prevents both mirror admission and final cleanup.
			hint := retired + ".warm.json"
			if tc.block {
				if err := os.Remove(hint); err != nil && !os.IsNotExist(err) {
					t.Fatal(err)
				}
				if err := os.Mkdir(hint, 0700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(hint, "block"), nil, 0600); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := w.Update(bg, ref, newReq(t, "truncate", 1), func(tx *Tx) ([]byte, error) {
				_, err := tx.Exec(bg, "DELETE FROM padding WHERE rowid>?", 32-tc.rows)
				return nil, err
			}); err != nil {
				t.Fatal(err)
			}
			e, err := n.enter(bg, ref.Key, nil, nil, true)
			if err != nil {
				t.Fatal(err)
			}
			err = n.syncFollower(bg, e, ref)
			n.leave(e)
			if err != nil {
				t.Fatal(err)
			}
			read := func() {
				t.Helper()
				var count int
				_, err := n.Read(bg, ref, 1, func(v *View) ([]byte, error) {
					return nil, v.QueryRow(bg, "SELECT count(*) FROM padding", nil, &count)
				})
				if err != nil || count != 32-tc.rows {
					t.Fatalf("rows %d, error %v", count, err)
				}
			}
			read()
			stats := n.Stats()
			if stats.ReusedCatchUps != 1 || stats.StagingBytes != 0 || (stats.CatchUpCopyBytes > 0) != tc.reuse {
				t.Fatalf("reused %d, idle %d, staging %d", stats.ReusedCatchUps, stats.CatchUpCopyBytes, stats.StagingBytes)
			}
			if tc.reuse {
				delta := initial.CatchUpCopyBytes - stats.CatchUpCopyBytes
				if delta <= 0 || initial.CacheBytes-stats.CacheBytes != 2*delta {
					t.Fatalf("image shrank by %d, cached bytes by %d", delta, initial.CacheBytes-stats.CacheBytes)
				}
			}
			if tc.block {
				if err := os.Remove(filepath.Join(hint, "block")); err != nil {
					t.Fatal(err)
				}
				n.sweepIdle(time.Now())
				if charge, want := stats.CacheBytes-n.Stats().CacheBytes, initial.CacheBytes-initial.CatchUpCopyBytes; charge != want {
					t.Fatalf("uncredited storage %d, want original image %d", charge, want)
				}
			}
			if next := advanceReader(t, w, n, ref, 2); (next == retired) != tc.reuse {
				t.Fatalf("reused retired path %v", next == retired)
			}
			read()
		})
	}
}
