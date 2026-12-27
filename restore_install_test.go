package garden

import "testing"

func TestWarmAttachChargedWhileDraining(t *testing.T) {
	_, n, ref := repeatedReader(t, 2, false)
	e, err := n.entity(ref.Key)
	if err != nil {
		t.Fatal(err)
	}
	defer n.drop(e)
	e.mu.Lock()
	n.park(e)
	e.mu.Unlock()
	base := n.Stats().WarmBytes
	if base == 0 {
		t.Fatal("missing warm image")
	}

	// Parked reads only need the shared gate initially. Hold it until the
	// attachment has moved and opened its file and is ready to install.
	e.rw.RLock()
	done := make(chan bool, 1)
	go func() { done <- n.attachWarm(bg, e, ref) }()
	waiting := waitForSwapWriter(&e.rw)
	during := n.Stats()
	need := n.cfg.Limits.CacheBytes - base
	_, admitted := n.reserveHeadroom(nil, need)
	if admitted {
		n.releaseHeadroom(need, nil)
	}
	e.rw.RUnlock()
	attached := <-done

	if !waiting || !attached {
		t.Fatalf("waiting=%v attached=%v", waiting, attached)
	}
	if during.CacheBytes != max(base, n.activationBytes(e.h)) || during.CacheBytes < e.db.Bytes() || during.WarmBytes != 0 || admitted {
		t.Fatalf("warm charge=%d during=%d warm=%d admitted=%v", base, during.CacheBytes, during.WarmBytes, admitted)
	}
	if after := n.Stats().CacheBytes; after == 0 || after != e.db.Bytes() {
		t.Fatalf("cache charge after attach=%d file bytes=%d", after, e.db.Bytes())
	}
}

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
