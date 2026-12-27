package garden

import "testing"

// A full snapshot replaces the file while an existing reader pins its
// predecessor. Both images must count until the swap completes.
func TestRestoreChargedWhileDraining(t *testing.T) {
	w, n, ref := repeatedReader(t, 2, false)
	if _, err := w.Update(bg, ref, newReq(t, "advance", 1), put("n", "1")); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Snapshot(bg, ref); err != nil {
		t.Fatal(err)
	}
	e, err := n.enter(bg, ref.Key, nil, nil, true)
	if err != nil {
		t.Fatal(err)
	}
	defer n.leave(e)
	base := n.Stats().CacheBytes
	e.rw.RLock() // same gate held throughout a ReadStale or ReadSet callback
	done := make(chan error, 1)
	go func() { done <- n.syncFollower(bg, e, ref) }()
	waiting := waitForSwapWriter(&e.rw)
	available := len(n.recoveries) == 0
	during := n.Stats().CacheBytes
	n.mu.Lock()
	// Probe the same admission check as a competing recovery spool.
	admitted := n.reclaim(nil, n.cfg.Limits.CacheBytes-base, false)
	n.mu.Unlock()
	e.rw.RUnlock()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	after := n.Stats().CacheBytes
	if !waiting || !available {
		t.Fatalf("waiting=%v recovery slot free=%v", waiting, available)
	}
	if after != e.db.Bytes() || during < base+(2<<20) || admitted {
		t.Fatalf("before=%d draining=%d after=%d live=%d admitted=%v", base, during, after, e.db.Bytes(), admitted)
	}
}
