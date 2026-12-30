package garden

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/OrdalieTech/big-garden/internal/head"
	"github.com/OrdalieTech/big-garden/internal/store"
	"github.com/OrdalieTech/big-garden/internal/storetest"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

func TestWarmAttachRollbackAccounting(t *testing.T) {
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

	e.mu.Lock()
	_, need := n.claimForAttach(e, ref.Incarnation, filepath.Join(n.dir, "missing-parent", "stage.db"))
	e.mu.Unlock()
	if need != 0 {
		t.Fatal("unexpected rename into missing directory")
	}
	if got := n.Stats(); got.CacheBytes != base || got.WarmBytes != base {
		t.Fatalf("failed rename changed warm=%d cache=%d", got.WarmBytes, got.CacheBytes)
	}

	wrong := ref
	wrong.Incarnation = head.NewID()
	if n.attachWarm(bg, e, wrong) {
		t.Fatal("attached an image from the wrong incarnation")
	}
	if got := n.Stats(); got.CacheBytes != base || got.WarmBytes != base {
		t.Fatalf("mismatched incarnation changed warm=%d cache=%d", got.WarmBytes, got.CacheBytes)
	}

	// With the rest of the cache pinned, an opened image could not
	// grow even by its SQLite side files. Do not lose the parked copy.
	pinned := n.cfg.Limits.CacheBytes - base
	if _, ok := n.reserveHeadroom(nil, pinned); !ok {
		t.Fatal("could not pin idle headroom")
	}
	if n.attachWarm(bg, e, ref) || n.Stats().WarmBytes != base {
		t.Fatal("moved the warm image without room to open it")
	}
	n.releaseHeadroom(pinned, nil)
	if !n.attachWarm(bg, e, ref) || n.Stats().WarmBytes != 0 {
		t.Fatal("correct incarnation was no longer attachable")
	}
}

func TestWarmAttachClearsChargeForMissingSource(t *testing.T) {
	_, n, ref := repeatedReader(t, 2, false)
	e, err := n.entity(ref.Key)
	if err != nil {
		t.Fatal(err)
	}
	defer n.drop(e)
	e.mu.Lock()
	n.park(e)
	e.mu.Unlock()
	warmPath := filepath.Join(n.warmDir, filepath.Base(head.EntityDir(ref.Key))+".db")
	if err := os.Remove(warmPath); err != nil {
		t.Fatal(err)
	}
	if n.attachWarm(bg, e, ref) {
		t.Fatal("attached a missing image")
	}
	if got := n.Stats().CacheBytes; got != 0 {
		t.Fatalf("missing file kept %d bytes charged", got)
	}
}

// warmNode opens a node on mem with its cache in dir, so a later node can
// find the warm tier an earlier one left there (D21).
func warmNode(t *testing.T, mem store.Store, id, dir string, mod func(*Limits)) *Node {
	t.Helper()
	cfg := Config{S3: s3.New(s3.Options{}), Bucket: "b", Prefix: "p", NodeID: id, CacheDir: dir, Key: testKey(),
		Limits: Limits{EntityBytes: 8 << 20, StorageAttemptTimeout: 200 * time.Millisecond, CommitTimeout: time.Second}}
	if mod != nil {
		mod(&cfg.Limits)
	}
	cfg, err := cfg.validate()
	if err != nil {
		t.Fatal(err)
	}
	n, err := open(bg, cfg, mem)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { n.Close(bg) })
	return n
}

// objectGets counts the GETs of objects (not heads) in mem's journal after seq.
func objectGets(mem faultStore, seq int) (n int) {
	for _, a := range mem.Journal() {
		if a.Seq > seq && a.Op == "get" && strings.Contains(a.Key, "/objects/") {
			n++
		}
	}
	return n
}

func random(n int) []byte {
	b := make([]byte, n)
	rand.Read(b)
	return b
}

func lastSeq(mem faultStore) int {
	j := mem.Journal()
	return j[len(j)-1].Seq
}

func writeN(t *testing.T, n *Node, ref Ref, from, count int) {
	t.Helper()
	for i := from; i < from+count; i++ {
		if _, err := n.Update(bg, ref, newReq(t, fmt.Sprint("w", i), 1), put(fmt.Sprint("k", i), strings.Repeat("v", 3000))); err != nil {
			t.Fatal(err)
		}
	}
}

func wantRows(t *testing.T, n *Node, ref Ref, count int) {
	t.Helper()
	got := readAll(t, n, ref)
	for i := range count {
		if got[fmt.Sprint("k", i)] == "" {
			t.Fatalf("row k%d missing after activation (%d rows)", i, len(got))
		}
	}
}

// takeOver moves ref to n.
func takeOver(t *testing.T, n *Node, key string) {
	t.Helper()
	route, err := n.Resolve(bg, key)
	if err == nil {
		_, err = n.Takeover(bg, route)
	}
	if err != nil {
		t.Fatal(err)
	}
}

func TestWarmAfterOpen(t *testing.T) {
	for _, mode := range []string{"hit", "damaged", "wrong namespace", "wrong size", "two readers"} {
		t.Run(mode, func(t *testing.T) {
			mem, dir := storetest.NewMem(), t.TempDir()
			owner := warmNode(t, mem, "owner", dir, nil)
			ref, _, err := owner.Create(bg, "late", newReq(t, "create", 1), createKV)
			if err != nil {
				t.Fatal(err)
			}
			writeN(t, owner, ref, 0, 3)
			reader := warmNode(t, mem, "reader", dir, nil)
			readers := []*Node{reader}
			if mode == "two readers" {
				readers = append(readers, warmNode(t, mem, "racer", dir, nil))
			}
			if err := owner.Close(bg); err != nil {
				t.Fatal(err)
			}
			hash := filepath.Base(head.EntityDir(ref.Key))
			name := filepath.Join(reader.warmDir, hash)
			if reader.hasWarmHead(ref.Key, ref.Incarnation) || reader.warmSize(ref.Key) != 0 {
				t.Fatal("late image should not be attached without verification")
			}
			switch mode {
			case "damaged":
				f, err := os.OpenFile(name+".db", os.O_RDWR, 0)
				if err != nil {
					t.Fatal(err)
				}
				var b [1]byte
				if _, err := f.ReadAt(b[:], 3*head.PageSize+100); err != nil {
					t.Fatal(err)
				}
				b[0] ^= 0xff
				if _, err := f.WriteAt(b[:], 3*head.PageSize+100); err != nil {
					t.Fatal(err)
				}
				if err := f.Close(); err != nil {
					t.Fatal(err)
				}
			case "wrong namespace":
				w := owner.warm[hash]
				h := *w.Head
				h.Namespace = head.NewID()
				w.Head = &h
				raw, err := json.Marshal(w)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(name+".json", raw, 0600); err != nil {
					t.Fatal(err)
				}
			case "wrong size":
				if err := os.Truncate(name+".db", reader.cfg.Limits.EntityBytes+head.PageSize); err != nil {
					t.Fatal(err)
				}
			}
			seq := lastSeq(mem)
			start, done := make(chan struct{}), make(chan struct{})
			for _, r := range readers {
				go func() {
					<-start
					_, err := r.Read(bg, ref, 1, func(*View) ([]byte, error) { return nil, nil })
					if err != nil {
						t.Errorf("read: %v", err)
					}
					done <- struct{}{}
				}()
			}
			close(start)
			for range readers {
				<-done
			}
			var hits uint64
			for _, r := range readers {
				wantRows(t, r, ref, 3)
				s := r.Stats()
				hits += s.WarmHits
				if s.CacheBytes > r.cfg.Limits.CacheBytes || s.WarmEntities != 0 || s.Activations != 1 {
					t.Fatalf("unexpected accounting %+v", s)
				}
			}
			want := uint64(0)
			if mode == "hit" || mode == "two readers" {
				want = 1
			}
			if gets := objectGets(mem, seq); hits != want || (gets == 0) != (mode == "hit") {
				t.Fatalf("hits=%d want %d, object GETs=%d", hits, want, gets)
			}
			if mode == "wrong size" || mode == "wrong namespace" {
				if _, err := os.Stat(name + ".db"); err != nil {
					t.Fatalf("ineligible file moved: %v", err)
				}
			}
		})
	}
}

// A successor can open while its predecessor is still running. Once the
// predecessor closes, even the first mutation can use its exact image.
// A second claimant must restore independently while the first holds it.
func TestWarmWriterAfterOpen(t *testing.T) {
	for _, mode := range []string{"restart", "takeover", "salvaged", "missing", "damaged", "missing counts", "stale", "already claimed"} {
		t.Run(mode, func(t *testing.T) {
			mem, dir := storetest.NewMem(), t.TempDir()
			owner := warmNode(t, mem, "owner", dir, nil)
			ref, _, err := owner.Create(bg, "late", newReq(t, "create", 1), createKV)
			if err != nil {
				t.Fatal(err)
			}
			writeN(t, owner, ref, 0, 1)
			id := "owner"
			if mode == "takeover" {
				id = "successor"
			}
			writer := warmNode(t, mem, id, dir, nil)
			if err := owner.Close(bg); err != nil {
				t.Fatal(err)
			}
			hash := filepath.Base(head.EntityDir(ref.Key))
			name := filepath.Join(writer.warmDir, hash)
			switch mode {
			case "salvaged":
				// Simulate a settled session left behind by a crash. A peer
				// opening after the writer will salvage this pair.
				dead := filepath.Join(dir, head.NewID().String())
				if err := os.Mkdir(dead, 0700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(dead, "lock"), nil, 0600); err != nil {
					t.Fatal(err)
				}
				db := filepath.Join(dead, "image.db")
				if err := os.Rename(name+".db", db); err != nil {
					t.Fatal(err)
				}
				if err := os.Rename(name+".json", db+".warm.json"); err != nil {
					t.Fatal(err)
				}
				if warmNode(t, mem, "salvager", dir, nil).Stats().WarmEntities != 1 {
					t.Fatal("peer did not salvage settled image")
				}
			case "missing":
				if err := os.Remove(name + ".db"); err != nil {
					t.Fatal(err)
				}
			case "damaged":
				data, err := os.ReadFile(name + ".db")
				if err != nil {
					t.Fatal(err)
				}
				data[len(data)-1] ^= 1
				if err := os.WriteFile(name+".db", data, 0600); err != nil {
					t.Fatal(err)
				}
			case "missing counts":
				w := owner.warm[hash]
				refs := links(w.Head)
				delete(w.Pages, refs[len(refs)-1].SHA256)
				data, err := json.Marshal(w)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(name+".json", data, 0600); err != nil {
					t.Fatal(err)
				}
			case "stale":
				other := warmNode(t, mem, id, t.TempDir(), nil)
				if _, err := other.Update(bg, ref, newReq(t, "advance", 1), put("k0", "newer")); err != nil {
					t.Fatal(err)
				}
			case "already claimed":
				reader := warmNode(t, mem, "reader", dir, nil)
				wantRows(t, reader, ref, 1)
				if reader.Stats().WarmHits != 1 {
					t.Fatal("reader did not claim the parked image")
				}
			}
			before := lastSeq(mem)
			if mode == "takeover" {
				_, err := writer.Update(bg, ref, newReq(t, "denied", 1), put("denied", "bad"))
				wantCode(t, err, CodeNotOwner)
				takeOver(t, writer, ref.Key)
			}
			if mode == "missing counts" {
				takeOver(t, writer, ref.Key)
				// A read still benefits from the intact image skipped by the writer.
				reader := warmNode(t, mem, "reader", dir, nil)
				wantRows(t, reader, ref, 1)
				if reader.Stats().WarmHits != 1 {
					t.Fatal("incomplete replay counts cost a verified read")
				}
			}
			writeN(t, writer, ref, 1, 1)
			gets, s := objectGets(mem, before), writer.Stats()
			t.Logf("object GETs=%d activation bytes=%d", gets, s.ActivationBytes)
			hit := mode == "restart" || mode == "takeover" || mode == "salvaged"
			if (gets == 0) != hit || (s.ActivationBytes == 0) != hit || (s.WarmHits == 1) != hit ||
				s.Activations != 1 || s.WarmEntities != 0 || s.CacheBytes > writer.cfg.Limits.CacheBytes {
				t.Fatalf("unexpected activation %+v", s)
			}
			if mode == "stale" {
				if _, err := os.Stat(name + ".db"); err != nil {
					t.Fatalf("ineligible file moved: %v", err)
				}
			}
			if err := writer.Evict(bg, ref); err != nil {
				t.Fatal(err)
			}
			got := readAll(t, writer, ref)
			next := strings.Repeat("v", 3000)
			old := next
			if mode == "stale" {
				old = "newer"
			}
			if len(got) != 2 || got["k0"] != old || got["k1"] != next {
				t.Fatal("published rows differ after cold recovery")
			}
		})
	}
}

func TestWarmTier(t *testing.T) {
	plaintextOnly(t)
	mem := storetest.NewMem()
	dir := t.TempDir()
	a := warmNode(t, mem, "a", dir, nil)
	ref, _, err := a.Create(bg, "k", newReq(t, "c", 1), createKV)
	if err != nil {
		t.Fatal(err)
	}
	writeN(t, a, ref, 0, 40) // past the inline tail: uploaded deltas
	a.Close(bg)

	t.Run("hit after restart", func(t *testing.T) {
		a2 := warmNode(t, mem, "a", dir, nil)
		if s := a2.Stats(); s.WarmEntities != 1 || s.WarmBytes == 0 {
			t.Fatalf("restart lost the warm file: %+v", s)
		}
		takeOver(t, a2, "k") // a's session is gone: a2 is another owner
		seq := lastSeq(mem)
		wantRows(t, a2, ref, 40)
		if s := a2.Stats(); s.WarmHits+s.CatchUps != 1 || objectGets(mem, seq) != 0 {
			t.Fatalf("not a warm activation: hits %d, catch-ups %d, object GETs %d", s.WarmHits, s.CatchUps, objectGets(mem, seq))
		}
		a2.Close(bg)
	})

	t.Run("catch-up after writes elsewhere", func(t *testing.T) {
		b := warmNode(t, mem, "b", t.TempDir(), nil)
		takeOver(t, b, "k")
		writeN(t, b, ref, 40, 12)
		h := b.Stats()
		b.Close(bg)
		a3 := warmNode(t, mem, "a", dir, nil)
		takeOver(t, a3, "k")
		seq := lastSeq(mem)
		wantRows(t, a3, ref, 52)
		s := a3.Stats()
		if s.CatchUps != 1 || s.WarmHits != 0 {
			t.Fatalf("want one catch-up: %+v (writer %+v)", s, h)
		}
		cur, _ := mem.Peek(head.HeadKey("k"))
		hd, _ := head.Decode(cur.Body)
		if gets := objectGets(mem, seq); gets > len(hd.Deltas) {
			t.Fatalf("catch-up fetched %d objects, the head has %d deltas", gets, len(hd.Deltas))
		}
		a3.Close(bg)
	})

	t.Run("cold when the file is corrupt", func(t *testing.T) {
		files, _ := filepath.Glob(filepath.Join(dir, "warm", "*", "*.db"))
		if len(files) != 1 {
			t.Fatalf("warm files: %v", files)
		}
		f, err := os.OpenFile(files[0], os.O_RDWR, 0)
		if err != nil {
			t.Fatal(err)
		}
		f.WriteAt([]byte{0xff, 0x00, 0xff}, 3*4096+100)
		f.Close()
		a4 := warmNode(t, mem, "a", dir, nil)
		takeOver(t, a4, "k")
		wantRows(t, a4, ref, 52)
		if s := a4.Stats(); s.WarmHits+s.CatchUps != 0 || s.Activations != 1 {
			t.Fatalf("a corrupt warm file must activate cold: %+v", s)
		}
		a4.Close(bg)
	})

	t.Run("cold after a snapshot elsewhere", func(t *testing.T) {
		b := warmNode(t, mem, "b", t.TempDir(), nil)
		takeOver(t, b, "k")
		b.skipMaintenance = true // uploaded deltas pile up to MaxDeltas: the next write snapshots
		for i := range head.MaxDeltas + 4 {
			if _, err := b.Update(bg, ref, newReq(t, fmt.Sprint("big", i), 1), put("big", hex.EncodeToString(random(40<<10)))); err != nil {
				t.Fatal(err)
			}
		}
		b.Close(bg)
		cur, _ := mem.Peek(head.HeadKey("k"))
		if hd, _ := head.Decode(cur.Body); hd.Snapshot.MaxSequence <= 53 {
			t.Fatalf("no snapshot past the parked image: %+v", hd.Snapshot)
		}
		a5 := warmNode(t, mem, "a", dir, nil)
		takeOver(t, a5, "k")
		wantRows(t, a5, ref, 52)
		if s := a5.Stats(); s.WarmHits+s.CatchUps != 0 || s.Activations != 1 {
			t.Fatalf("want a cold activation: %+v", s)
		}
		a5.Close(bg)
	})

	t.Run("evict forces cold", func(t *testing.T) {
		a6 := warmNode(t, mem, "a", dir, nil)
		takeOver(t, a6, "k")
		readAll(t, a6, ref)
		if err := a6.Evict(bg, ref); err != nil {
			t.Fatal(err)
		}
		readAll(t, a6, ref)
		if s := a6.Stats(); s.Activations != 2 || s.WarmHits+s.CatchUps != 1 {
			t.Fatalf("Evict must leave nothing warm: %+v", s)
		}
	})
}

// TestWarmBudget: warm files count in CacheBytes and the least recently used
// go first.
func TestWarmBudget(t *testing.T) {
	mem := storetest.NewMem()
	n := warmNode(t, mem, "a", t.TempDir(), func(l *Limits) {
		l.EntityBytes, l.CacheBytes, l.ResidentEntities, l.Recoveries = 1<<20, 2<<20+512<<10, 2, 1
	})
	var refs []Ref
	for i := range 20 {
		ref, _, err := n.Create(bg, fmt.Sprint("e", i), newReq(t, fmt.Sprint("c", i), 1), createKV)
		if err != nil {
			t.Fatal(err)
		}
		writeN(t, n, ref, 0, 20)
		refs = append(refs, ref)
	}
	s := n.Stats()
	if s.WarmEntities == 0 || s.WarmEvictions == 0 || s.CacheBytes > 2<<20+512<<10 {
		t.Fatalf("want parked and evicted entities within the budget: %+v", s)
	}
	var lru Ref // the least recently used warm entity: fit must not evict its own file to activate it
	n.wmu.Lock()
	for _, ref := range refs {
		w, ok := n.warm[filepath.Base(head.EntityDir(ref.Key))]
		if old, had := n.warm[filepath.Base(head.EntityDir(lru.Key))]; ok && (!had || w.used.Before(old.used)) {
			lru = ref
		}
	}
	n.wmu.Unlock()
	wantRows(t, n, lru, 20)
	if s := n.Stats(); s.WarmHits != 1 {
		t.Fatalf("the least recently used warm entity did not activate warm: %+v", s)
	}
	for _, ref := range refs {
		wantRows(t, n, ref, 20)
	}
	n.wmu.Lock() // the kept total matches the files after parks, claims and evictions
	var sum int64
	for _, w := range n.warm {
		sum += w.bytes
	}
	if sum != n.warmUsed {
		t.Errorf("warm bytes %d, files %d", n.warmUsed, sum)
	}
	n.wmu.Unlock()
}

// TestWarmActivationCost (GARDEN_MEASURE=1, best with GARDEN_TEST_S3=1)
// logs median activation latency and object bytes of a warm hit, a catch-up
// after three updates elsewhere, and a cold restore, at 1 and 16 MiB (D21).
func TestWarmActivationCost(t *testing.T) {
	if os.Getenv("GARDEN_MEASURE") == "" {
		t.Skip("GARDEN_MEASURE is not set")
	}
	mem := newStore(t)
	a := testNode(t, mem, "a", func(l *Limits) {
		l.EntityBytes, l.StorageAttemptTimeout, l.CommitTimeout = 64<<20, 10*time.Second, 30*time.Second
	})
	b := testNode(t, mem, "b", func(l *Limits) {
		l.EntityBytes, l.StorageAttemptTimeout, l.CommitTimeout = 64<<20, 10*time.Second, 30*time.Second
	})
	for _, size := range []int{1 << 20, 16 << 20} {
		key := fmt.Sprint("m", size>>20)
		ref, _, err := a.Create(bg, key, newReq(t, key, 1), createKV)
		if err != nil {
			t.Fatal(err)
		}
		for i := range size / (256 << 10) {
			if _, err := a.Update(bg, ref, newReq(t, fmt.Sprint(key, i), 1), put(fmt.Sprint("f", i), hex.EncodeToString(random(128<<10)))); err != nil {
				t.Fatal(err)
			}
		}
		park := func(n *Node) {
			e, err := n.enter(bg, key, nil, nil, false)
			if err != nil {
				t.Fatal(err)
			}
			n.park(e)
			n.leave(e)
		}
		median := func(name string, prep func(), op func()) {
			var ds []time.Duration
			s0 := a.Stats()
			for range 7 {
				prep()
				t0 := time.Now()
				op()
				ds = append(ds, time.Since(t0))
			}
			slices.Sort(ds)
			s1 := a.Stats()
			t.Logf("%2d MiB %-9s p50 %8v  max %8v  object bytes/activation %d  (hits %d, catch-ups %d)", size>>20, name, ds[3].Round(100*time.Microsecond),
				ds[6].Round(100*time.Microsecond), (s1.ActivationBytes-s0.ActivationBytes)/7, s1.WarmHits-s0.WarmHits, s1.CatchUps-s0.CatchUps)
		}
		readA := func() { readAll(t, a, ref) }
		median("warm hit", func() { park(a) }, readA)
		i := 0
		median("catch-up", func() {
			park(a)
			takeOver(t, b, key)
			for range 3 {
				i++
				if _, err := b.Update(bg, ref, newReq(t, fmt.Sprint(key, "b", i), 1), put(fmt.Sprint("b", i%5), "x")); err != nil {
					t.Fatal(err)
				}
			}
		}, func() { takeOver(t, a, key); readA() })
		median("cold", func() { a.Evict(bg, ref); takeOver(t, b, key) }, func() { takeOver(t, a, key); readA() })
	}
}

// TestWarmKeepsFileOnStoreError: a store failure while fetching the links of
// a catch-up puts the warm file back; the next activation catches up (D21).
func TestWarmKeepsFileOnStoreError(t *testing.T) {
	mem := storetest.NewMem()
	dir := t.TempDir()
	a := warmNode(t, mem, "a", dir, nil)
	ref, _, err := a.Create(bg, "k", newReq(t, "c", 1), createKV)
	if err != nil {
		t.Fatal(err)
	}
	writeN(t, a, ref, 0, 12)
	a.Close(bg)
	b := warmNode(t, mem, "b", t.TempDir(), nil)
	takeOver(t, b, "k")
	for i := range 2 { // uploaded deltas after a's file: the catch-up must GET them
		if _, err := b.Update(bg, ref, newReq(t, fmt.Sprint("big", i), 1), put(fmt.Sprint("big", i), hex.EncodeToString(random(40<<10)))); err != nil {
			t.Fatal(err)
		}
	}
	b.Close(bg)
	var failing atomic.Bool
	failing.Store(true)
	mem.SetPlan(func(at storetest.Attempt) storetest.MemFault {
		if failing.Load() && at.Op == "get" && strings.Contains(at.Key, "/objects/") {
			return storetest.MemFault{Reject: store.Unknown}
		}
		return storetest.MemFault{}
	})
	a2 := warmNode(t, mem, "a", dir, func(l *Limits) { l.StorageAttemptTimeout = 50 * time.Millisecond })
	route, err := a2.Resolve(bg, "k")
	if err == nil {
		_, err = a2.Takeover(bg, route)
	}
	if err == nil {
		t.Fatal("activation succeeded while object GETs fail")
	}
	if s := a2.Stats(); s.WarmEntities != 1 {
		t.Fatalf("a store error deleted the warm file: %+v", s)
	}
	failing.Store(false)
	takeOver(t, a2, "k")
	readAll(t, a2, ref)
	if s := a2.Stats(); s.CatchUps != 1 {
		t.Fatalf("want a catch-up after the store recovered: %+v", s)
	}
}

// TestWarmAttachCorruptDoesNotPoisonS3 verifies that a warm file corrupted on
// disk (e.g. a torn OS crash write) attached via ReadStale is verified before
// any strong Read or Update, falling back to cold restore instead of computing
// a corrupted rolling checksum and poisoning S3.
func TestWarmAttachCorruptDoesNotPoisonS3(t *testing.T) {
	mem := storetest.NewMem()
	dir := t.TempDir()
	a := warmNode(t, mem, "a", dir, nil)
	ref, _, err := a.Create(bg, "k", newReq(t, "c0", 1), createKV)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Update(bg, ref, newReq(t, "u0", 1), put("k0", strings.Repeat("x", 500))); err != nil {
		t.Fatal(err)
	}
	a.Close(bg)

	// Corrupt a data page in the warm file without touching _state_meta.
	files, _ := filepath.Glob(filepath.Join(dir, "warm", "*", "*.db"))
	if len(files) != 1 {
		t.Fatalf("warm files: %v", files)
	}
	f, err := os.OpenFile(files[0], os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	var b [1]byte
	if _, err := f.ReadAt(b[:], 3*4096+100); err != nil {
		f.Close()
		t.Fatal(err)
	}
	b[0] ^= 0xff
	if _, err := f.WriteAt(b[:], 3*4096+100); err != nil {
		f.Close()
		t.Fatal(err)
	}
	f.Close()

	a2 := warmNode(t, mem, "a", dir, nil)
	if _, err := a2.ReadStale(bg, ref, 1, 5*time.Second, func(v *View) ([]byte, error) { return nil, nil }); err != nil {
		t.Fatalf("ReadStale attach warm: %v", err)
	}
	if _, err := a2.Update(bg, ref, newReq(t, "u1", 1), put("k0", strings.Repeat("y", 500))); err != nil {
		t.Fatalf("Update after corrupt warm attach: %v", err)
	}
	a2.Close(bg)

	// A cold node must restore cleanly from S3 with no corruption.
	cold := warmNode(t, mem, "cold", t.TempDir(), nil)
	got := readAll(t, cold, ref)
	if got["k0"] != strings.Repeat("y", 500) {
		t.Fatalf("cold restore got %q", got["k0"])
	}
}

// TestWarmHintDamagedHeadDoesNotPoisonS3 verifies that a warm sidecar with a
// tampered Head.Snapshot.Key (keeping the real ETag) cannot bypass head
// validation via 304 and poison S3 on a subsequent implicit takeover/Update.
func TestWarmHintDamagedHeadDoesNotPoisonS3(t *testing.T) {
	mem := storetest.NewMem()
	dir := t.TempDir()
	a := warmNode(t, mem, "a", dir, nil)
	ref, _, err := a.Create(bg, "k", newReq(t, "c0", 1), createKV)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Update(bg, ref, newReq(t, "u0", 1), put("k0", "v0")); err != nil {
		t.Fatal(err)
	}
	a.Close(bg)

	// Tamper with Snapshot.Key inside the warm .json hint while keeping ETag intact.
	hints, _ := filepath.Glob(filepath.Join(dir, "warm", "*", "*.json"))
	if len(hints) != 1 {
		t.Fatalf("warm hints: %v", hints)
	}
	raw, err := os.ReadFile(hints[0])
	if err != nil {
		t.Fatal(err)
	}
	var w warmFile
	if err := json.Unmarshal(raw, &w); err != nil {
		t.Fatal(err)
	}
	w.Head.Snapshot.Key = head.ObjectKey("k", w.Head.Incarnation, 0, head.NewID(), w.Head.Snapshot.SHA256)
	b, _ := json.Marshal(w)
	if err := os.WriteFile(hints[0], b, 0o600); err != nil {
		t.Fatal(err)
	}

	a2 := warmNode(t, mem, "a", dir, nil)
	if _, err := a2.ReadStale(bg, ref, 1, 5*time.Second, func(v *View) ([]byte, error) { return nil, nil }); err != nil {
		t.Fatalf("ReadStale attach warm: %v", err)
	}
	if _, err := a2.Update(bg, ref, newReq(t, "u1", 1), put("k0", "v1")); err != nil {
		t.Fatalf("Update after tampered warm hint: %v", err)
	}
	a2.Close(bg)

	cold := warmNode(t, mem, "cold", t.TempDir(), nil)
	if got := readAll(t, cold, ref); got["k0"] != "v1" {
		t.Fatalf("cold restore got %q, want v1", got["k0"])
	}
}

func TestWarmVerificationBound(t *testing.T) {
	mem, dir := storetest.NewMem(), t.TempDir()
	n := warmNode(t, mem, "a", dir, nil)
	ref, _, err := n.Create(bg, "warm", newReq(t, "create", 1), createKV)
	if err != nil {
		t.Fatal(err)
	}
	if err = n.Close(bg); err != nil {
		t.Fatal(err)
	}
	n = warmNode(t, mem, "a", dir, func(l *Limits) { l.Recoveries = 1 })
	if cap(n.verifyWarm) != 1 {
		t.Fatal("warm verification does not respect Recoveries")
	}
	n.verifyWarm.Lock()
	before := lastSeq(mem)
	read := func() {
		t.Helper()
		ctx, cancel := context.WithTimeout(bg, 2*time.Second)
		defer cancel()
		if _, err := n.ReadStale(ctx, ref, 1, time.Hour, func(v *View) ([]byte, error) { return nil, nil }); err != nil {
			t.Fatal(err)
		}
	}
	read()
	e, err := n.entity(ref.Key)
	if err != nil {
		t.Fatal(err)
	}
	defer n.drop(e)
	for deadline := time.Now().Add(2 * time.Second); ; {
		if lastSeq(mem) > before && e.mu.TryLock() {
			e.mu.Unlock()
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("background verifier did not yield the entity lock")
		}
		time.Sleep(time.Millisecond)
	}
	read()
	if _, valid := e.validAge(); valid {
		t.Fatal("admitted an unverified image")
	}
	select {
	case n.recoveries <- struct{}{}:
		<-n.recoveries
	default:
		t.Fatal("verification consumed the cold recovery slot")
	}
	// A foreground writer must not wait for another key's disk scan.
	ctx, cancel := context.WithTimeout(bg, 2*time.Second)
	defer cancel()
	if _, err := n.Update(ctx, ref, newReq(t, "update", 1), put("k", "new")); err != nil {
		t.Fatal(err)
	}
	n.verifyWarm.Unlock()
	for deadline := time.Now().Add(2 * time.Second); ; {
		if !e.refreshing.Load() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("queued verification did not finish")
		}
		time.Sleep(time.Millisecond)
	}
	if got := readAll(t, n, ref); got["k"] != "new" {
		t.Fatalf("queued scan lost a foreground update: %v", got)
	}
}

func TestWarmSmallVerificationPassesLargeScan(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		mem, dir := storetest.NewMem(), t.TempDir()
		n := warmNode(t, mem, "a", dir, nil)
		ref, _, err := n.Create(bg, "ordinary", newReq(t, "create", 1), func(tx *Tx) ([]byte, error) {
			if _, err := createKV(tx); err != nil {
				return nil, err
			}
			_, err := tx.Exec(bg, "CREATE TABLE padding(value BLOB); WITH RECURSIVE seq(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM seq WHERE x<64) INSERT INTO padding SELECT zeroblob(32768) FROM seq")
			return nil, err
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := n.Close(bg); err != nil {
			t.Fatal(err)
		}
		n = warmNode(t, mem, "a", dir, func(l *Limits) { l.EntityBytes = 2 << 30; l.Recoveries = 1 })
		const split = largeWarmVerificationBytes / head.PageSize
		large := n.warmVerifyGate(&head.Head{PageCount: split + 1})
		if large == n.warmVerifyGate(&head.Head{PageCount: split}) || cap(large) != 1 || cap(n.verifyWarm) != 1 {
			t.Fatal("expected separate bounded warm lanes")
		}
		large.Lock()
		n.verifyPace.Interval = time.Second
		e, err := n.entity(ref.Key)
		if err != nil {
			t.Fatal(err)
		}
		defer n.drop(e)
		if _, err := n.ReadStale(bg, ref, 1, time.Hour, func(*View) ([]byte, error) { return nil, nil }); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if _, valid := e.validAge(); valid || len(n.verifyWarm) != 1 {
			t.Fatal("ordinary checksum scan did not start with the shared pace")
		}
		time.Sleep(3 * time.Second)
		synctest.Wait()
		if _, valid := e.validAge(); !valid || e.unverified.Load() || len(n.verifyWarm) != 0 {
			t.Fatal("ordinary image did not verify while the large slot was occupied")
		}
		large.Unlock()
		before := time.Now()
		if err := n.verifyResident(bg, e.db, e.h); err != nil || time.Since(before) != 0 {
			t.Fatalf("idle small check was paced: elapsed=%v err=%v", time.Since(before), err)
		}
	})
}

func warmStableRow(t *testing.T, damage bool) (*storetest.Mem, *Node, *Node, Ref, string) {
	t.Helper()
	const stable = "unchanged base row"
	mem, dir := storetest.NewMem(), t.TempDir()
	writer := testNode(t, mem, "writer", nil)
	ref, _, err := writer.Create(bg, "queued", newReq(t, "create", 1), func(tx *Tx) ([]byte, error) {
		if _, err := createKV(tx); err != nil {
			return nil, err
		}
		if _, err := tx.Exec(bg, "CREATE TABLE stable(v TEXT)"); err != nil {
			return nil, err
		}
		_, err := tx.Exec(bg, "INSERT INTO stable VALUES (?)", stable)
		return nil, err
	})
	if err != nil {
		t.Fatal(err)
	}
	reader := warmNode(t, mem, "reader", dir, nil)
	readAll(t, reader, ref)
	if err := reader.Close(bg); err != nil {
		t.Fatal(err)
	}
	if damage {
		// The next delta never touches this table.
		path := filepath.Join(reader.warmDir, filepath.Base(head.EntityDir(ref.Key))+".db")
		raw, err := os.ReadFile(path)
		if err != nil || bytes.Count(raw, []byte(stable)) != 1 {
			t.Fatalf("warm fixture: %v", err)
		}
		raw[bytes.Index(raw, []byte(stable))] ^= 1
		if err := os.WriteFile(path, raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
	n := warmNode(t, mem, "reader", dir, func(l *Limits) { l.Recoveries = 1 })
	return mem, writer, n, ref, stable
}

// A warm ReadStale hint can be present at claim time. A fresh route or
// successful ownership CAS proves the head, not the contents of the file.
func TestTakeoverVerifiesAttachedWarm(t *testing.T) {
	for _, tc := range []struct {
		name            string
		damage, offline bool
	}{
		{"clean", false, false}, {"restore", true, false}, {"offline", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem, _, n, ref, stable := warmStableRow(t, tc.damage)
			e, err := n.entity(ref.Key)
			if err != nil {
				t.Fatal(err)
			}
			defer n.drop(e)
			if !n.attachWarm(bg, e, ref) || !e.unverified.Load() {
				t.Fatal("missing warm attachment")
			}
			if err = e.mu.lock(bg); err != nil {
				t.Fatal(err)
			}
			err = n.fetch(bg, e, ref.Incarnation, "")
			_, valid := e.validAge()
			e.mu.Unlock()
			if err != nil {
				t.Fatal(err)
			}
			if valid {
				t.Error("unverified image reports a finite validation age")
			}
			before := lastSeq(mem)
			if tc.offline {
				mem.SetPlan(func(a storetest.Attempt) storetest.MemFault {
					if a.Op == "get" && strings.Contains(a.Key, "/objects/") {
						return storetest.MemFault{Body: func([]byte) []byte { return nil }}
					}
					return storetest.MemFault{}
				})
			}
			route, err := n.Resolve(bg, ref.Key)
			if err != nil {
				t.Fatal(err)
			}
			got, err := n.Takeover(bg, route)
			if tc.offline {
				if err == nil || e.db != nil {
					t.Fatal("takeover admitted a damaged image without a replacement")
				}
				var pe *Error
				if !errors.As(err, &pe) || pe.Route == nil || pe.Route.Epoch != route.Epoch+1 {
					t.Fatalf("missing acquired route: %v", err)
				}
				mem.SetPlan(nil)
				got, err = n.Takeover(bg, route)
			}
			if err != nil || got.Epoch != route.Epoch+1 || e.db == nil || e.unverified.Load() {
				t.Fatalf("takeover returned without a verified image: %v %v", got, err)
			}
			if _, ok := e.validAge(); !ok {
				t.Fatal("verified acquisition lost the head check")
			}
			if (objectGets(mem, before) > 0) != tc.damage {
				t.Fatal("expected object reads only for damaged image")
			}
			var v string
			_, err = n.Read(bg, ref, 1, func(view *View) ([]byte, error) { return nil, view.QueryRow(bg, "SELECT v FROM stable", nil, &v) })
			if err != nil || v != stable {
				t.Fatalf("restored %q: %v", v, err)
			}
		})
	}
}

// With room for two images, a failed replacement must still quarantine a
// known-bad base, whether verified against the head or before delta replay.
func TestWarmCorruptRestoreFailure(t *testing.T) {
	for _, deltas := range []int{0, 1} {
		t.Run(fmt.Sprintf("deltas=%d", deltas), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				mem, writer, n, ref, stable := warmStableRow(t, true)
				writeN(t, writer, ref, 0, deltas)
				before := lastSeq(mem)
				gate := make(chan struct{})
				mem.SetPlan(func(at storetest.Attempt) storetest.MemFault {
					if at.Op == "get" && strings.Contains(at.Key, "/objects/") {
						return storetest.MemFault{Hold: gate, Body: func([]byte) []byte { return nil }}
					}
					return storetest.MemFault{}
				})
				var got string
				read := func() (Result, error) {
					return n.ReadStale(bg, ref, 1, time.Hour, func(v *View) ([]byte, error) {
						return nil, v.QueryRow(bg, "SELECT v FROM stable", nil, &got)
					})
				}
				// Attach the hint, starting the background check.
				if _, err := n.ReadStale(bg, ref, 1, time.Hour, text("SELECT 'ready'")); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				if objectGets(mem, before) == 0 {
					close(gate)
					t.Fatal("expected a cold restore")
				}
				// The replacement is still blocked. A federated reader must not
				// enter the callback with the damaged member.
				entered := false
				_, setErr := n.ReadSet(bg, map[string]Member{"base": {ref, 1}}, time.Hour, func(*View) ([]byte, error) { entered = true; return nil, nil })
				close(gate)
				synctest.Wait()
				if entered {
					t.Fatal("read set served damaged row during cold restore")
				}
				wantCode(t, setErr, CodeUnavailable)
				got = ""
				_, err := read()
				if got != "" {
					t.Fatalf("served %q after checksum failure", got)
				}
				wantCode(t, err, CodeUnavailable)
				synctest.Wait()

				mem.SetPlan(nil)
				time.Sleep(2 * time.Second) // expire refresh backoff
				_, err = read()             // trigger cold activation
				wantCode(t, err, CodeUnavailable)
				synctest.Wait()
				res, err := read()
				if err != nil || got != stable || res.Version.Sequence != uint64(1+deltas) {
					t.Fatalf("recovered row = %q, version %v, %v", got, res.Version, err)
				}
			})
		})
	}
}

// A different entity owns the only scan slot through both a 304 and a
// publication. No caller retries or foreground reads drive the catch-up.
func TestWarmQueuedFollowerAdvances(t *testing.T) {
	for _, damage := range []bool{false, true} {
		t.Run(fmt.Sprintf("damage=%v", damage), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				mem, writer, n, ref, stable := warmStableRow(t, damage)
				n.verifyWarm.Lock()
				e, err := n.entity(ref.Key)
				if err != nil {
					t.Fatal(err)
				}
				defer n.drop(e)
				if _, err := n.ReadStale(bg, ref, 1, time.Hour, func(*View) ([]byte, error) { return nil, nil }); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				before := lastSeq(mem)
				time.Sleep(6 * time.Second)
				synctest.Wait()
				if lastSeq(mem) != before {
					t.Fatal("idle warm reader polled storage")
				}
				read := func() {
					time.Sleep(time.Second)
					if _, err := n.ReadStale(bg, ref, 1, 2*time.Second, func(*View) ([]byte, error) { return nil, nil }); err != nil {
						t.Fatal(err)
					}
					time.Sleep(5 * time.Second)
					synctest.Wait()
				}
				read()
				j := mem.Journal()
				if a := j[len(j)-1]; a.Seq != before+1 || a.Cond == "" || a.Outcome != store.NotModified {
					t.Fatal("expected a conditional head check while queued")
				}
				if _, valid := e.validAge(); valid || !e.unverified.Load() || !e.refreshing.Load() {
					t.Fatal("304 admitted the unverified image or ended the refresh")
				}
				writeN(t, writer, ref, 0, 1)
				read()
				if e.refreshing.Load() || e.h.Sequence != 2 || e.unverified.Load() || (!damage && n.Stats().CatchUps != 1) {
					t.Fatal("did not publish a checked image before checksum admission")
				}
				var got string
				_, err = n.ReadStale(bg, ref, 1, time.Hour, func(v *View) ([]byte, error) {
					return nil, v.QueryRow(bg, "SELECT v FROM stable", nil, &got)
				})
				if err != nil || got != stable {
					t.Fatalf("unchanged row = %q, %v", got, err)
				}
				n.verifyWarm.Unlock()
				if len(n.verifyWarm) != 0 {
					t.Fatal("verification slot leaked")
				}
			})
		})
	}
}

func warmBehind(t *testing.T, deltas int) (*storetest.Mem, *Node, Ref) {
	t.Helper()
	mem, dir := storetest.NewMem(), t.TempDir()
	writer := testNode(t, mem, "writer", nil)
	ref, _, err := writer.Create(bg, "retry", newReq(t, "create", 1), createKV)
	if err != nil {
		t.Fatal(err)
	}
	reader := warmNode(t, mem, "reader", dir, nil)
	readAll(t, reader, ref)
	if err := reader.Close(bg); err != nil {
		t.Fatal(err)
	}
	for range deltas {
		if _, err := writer.Update(bg, ref, newReq(t, "update", 1), put("k", hex.EncodeToString(random(40<<10)))); err != nil {
			t.Fatal(err)
		}
	}
	return mem, warmNode(t, mem, "reader", dir, nil), ref
}

func TestWarmStrongDeltaRetry(t *testing.T) {
	const deltas = 3
	mem, n, ref := warmBehind(t, deltas)
	before := lastSeq(mem)
	var failed atomic.Bool
	mem.SetPlan(func(at storetest.Attempt) storetest.MemFault {
		if at.Op == "get" && strings.Contains(at.Key, "/objects/") && !failed.Swap(true) {
			return storetest.MemFault{Reject: store.Unknown}
		}
		return storetest.MemFault{}
	})
	if got := readAll(t, n, ref); len(got["k"]) != 80<<10 {
		t.Fatal("missing updated row")
	}
	want := deltas + 1
	if testKey() != nil {
		want += deltas // sealed headers
	}
	if gets := objectGets(mem, before); gets != want || n.Stats().CatchUps != 1 {
		t.Fatalf("want %d delta GETs and one catch-up, got %d GETs and %d catch-ups", want, gets, n.Stats().CatchUps)
	}
}

func TestWarmStrongDeltaRejected(t *testing.T) {
	mem, n, ref := warmBehind(t, 1)
	before := lastSeq(mem)
	mem.SetPlan(func(at storetest.Attempt) storetest.MemFault {
		if at.Op == "get" && strings.Contains(at.Key, "/objects/") {
			return storetest.MemFault{Reject: store.Failed}
		}
		return storetest.MemFault{}
	})
	_, err := n.Read(bg, ref, 1, func(*View) ([]byte, error) { return nil, nil })
	wantCode(t, err, CodeUnavailable)
	if gets := objectGets(mem, before); gets != 1 || n.Stats().WarmEntities != 1 {
		t.Fatalf("want one rejected GET and a parked base, got %d GETs and %d warm entities", gets, n.Stats().WarmEntities)
	}
}

func TestWarmFollowerDeltaRetry(t *testing.T) {
	mem, n, ref := warmBehind(t, 1)
	e, err := n.entity(ref.Key)
	if err != nil {
		t.Fatal(err)
	}
	defer n.drop(e)
	if !n.attachWarm(bg, e, ref) {
		t.Fatal("warm attach failed")
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	base := e.db
	mem.SetPlan(func(at storetest.Attempt) storetest.MemFault {
		if at.Op == "get" && strings.Contains(at.Key, "/objects/") {
			return storetest.MemFault{Reject: store.Unknown}
		}
		return storetest.MemFault{}
	})
	wantCode(t, n.syncFollower(bg, e, ref), CodeUnavailable)
	if _, valid := e.validAge(); valid || e.behindSince.Load() == 0 || e.h.Sequence != 1 || e.etag != "" {
		t.Fatal("failed delta admitted a stale base")
	}
	if e.db != base || e.unverified.Load() {
		t.Fatal("failed delta lost the completed base verification")
	}
	mem.SetPlan(nil)
	if err := n.syncFollower(bg, e, ref); err != nil {
		t.Fatal(err)
	}
	if _, valid := e.validAge(); !valid || e.h.Sequence != 2 || n.Stats().CatchUps != 1 {
		t.Fatal("did not catch up on retry")
	}
}

// Once admitted, a large image can outlast the queued follower's polling
// interval. The last read occurs during the checksum, before publication.
func TestWarmActiveScanPublication(t *testing.T) {
	for _, mode := range []string{"idle", "unchanged", "changed", "saturated"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				mem, dir := storetest.NewMem(), t.TempDir()
				large := func(l *Limits) { l.EntityBytes = 48 << 20; l.Recoveries = 1 }
				writer := warmNode(t, mem, "writer", t.TempDir(), large)
				ref, _, err := writer.Create(bg, "scanning", newReq(t, "create", 1), func(tx *Tx) ([]byte, error) {
					if _, err := createKV(tx); err != nil {
						return nil, err
					}
					_, err := tx.Exec(bg, "CREATE TABLE padding(value BLOB); WITH RECURSIVE seq(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM seq WHERE x<1056) INSERT INTO padding SELECT zeroblob(32768) FROM seq")
					return nil, err
				})
				if err != nil {
					t.Fatal(err)
				}
				reader := warmNode(t, mem, "reader", dir, large)
				readAll(t, reader, ref)
				if err := reader.Close(bg); err != nil {
					t.Fatal(err)
				}
				n := warmNode(t, mem, "reader", dir, large)
				n.verifyPace.Interval = 250 * time.Millisecond
				e, err := n.entity(ref.Key)
				if err != nil {
					t.Fatal(err)
				}
				defer n.drop(e)
				read := func() {
					t.Helper()
					if _, err := n.ReadStale(bg, ref, 1, 2*time.Second, func(*View) ([]byte, error) { return nil, nil }); err != nil {
						t.Fatal(err)
					}
					synctest.Wait()
				}
				read()
				time.Sleep(6 * time.Second)
				if mode != "idle" {
					read()
				}
				if _, valid := e.validAge(); valid || !e.refreshing.Load() || len(n.verifyWarm) != 1 {
					t.Fatal("expected ongoing verification without a freshness proof")
				}
				if mode == "changed" {
					writeN(t, writer, ref, 0, 1)
				}
				if mode == "saturated" {
					slots := n.st.(limited).sem
					for range cap(slots) {
						slots <- struct{}{}
						defer func() { <-slots }()
					}
				}
				before := lastSeq(mem)
				time.Sleep(4 * time.Second)
				synctest.Wait()
				if e.unverified.Load() || e.refreshing.Load() || len(n.verifyWarm) != 0 {
					t.Fatal("verification failed to settle")
				}
				switch mode {
				case "idle":
					if lastSeq(mem) != before {
						t.Fatal("unexpected storage request on idle image")
					}
				case "saturated":
					if lastSeq(mem) != before || e.retryAfter.Load() == 0 {
						t.Fatal("late head check should time out in admission and signal retry")
					}
				case "unchanged":
					j := mem.Journal()
					if a := j[len(j)-1]; a.Seq != before+1 || a.Cond == "" || a.Outcome != store.NotModified {
						t.Fatal("no conditional head check after a long, active scan")
					}
				case "changed":
					if e.h.Sequence != 2 || n.Stats().CatchUps != 1 {
						t.Fatalf("last requested image stayed at sequence %d, catch-ups=%d", e.h.Sequence, n.Stats().CatchUps)
					}
					wantRows(t, n, ref, 1)
				}
			})
		})
	}
}

// CAS runs within the commit budget even if the caller stops waiting.
// Keep the claim and hint, but do not grant it a validation timestamp.
func TestClaimCancelledWhileAttaching(t *testing.T) {
	mem, _, n, ref, _ := warmStableRow(t, false)
	e, err := n.entity(ref.Key)
	if err != nil {
		t.Fatal(err)
	}
	defer n.drop(e)
	if !n.attachWarm(bg, e, ref) {
		t.Fatal("warm attachment")
	}
	route, err := n.Resolve(bg, ref.Key)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(bg)
	defer cancel()
	mem.SetPlan(func(a storetest.Attempt) storetest.MemFault {
		if a.Op == "cas" && a.Key == head.HeadKey(ref.Key) {
			cancel()
		}
		return storetest.MemFault{}
	})
	_, err = n.Takeover(ctx, route)
	var pe *Error
	_, valid := e.validAge()
	if !errors.As(err, &pe) || !errors.Is(err, context.Canceled) || pe.Route == nil || pe.Route.Epoch != route.Epoch+1 || valid || !e.unverified.Load() {
		t.Fatal("canceled claim", err)
	}
	mem.SetPlan(nil)
	if r, err := n.Takeover(bg, route); err != nil || r.Epoch != route.Epoch+1 || e.unverified.Load() {
		t.Fatal(r, err)
	}
}

func TestTakeoverWithoutReplay(t *testing.T) {
	mem, owner, n, ref, _ := warmStableRow(t, false)
	writeN(t, owner, ref, 0, 1)
	readAll(t, n, ref)
	e, err := n.entity(ref.Key)
	if err != nil {
		t.Fatal(err)
	}
	defer n.drop(e)
	if len(links(e.h)) < 2 {
		t.Fatal("need replay suffix")
	}
	e.pages = nil // verified follower, missing the replacement link counts
	before, db := lastSeq(mem), e.db
	takeOver(t, n, ref.Key)
	if e.db != db || objectGets(mem, before) > 0 {
		t.Fatal("replay counts should only be needed at mutation")
	}
	writeN(t, n, ref, 1, 1)
	if len(e.pages) != len(links(e.h)) {
		t.Fatal("replay counts not restored")
	}
	wantRows(t, owner, ref, 2)
}

func TestTakeoverRestoreLost(t *testing.T) {
	mem := storetest.NewMem()
	writer := testNode(t, mem, "writer", nil)
	ref, _, err := writer.Create(bg, "remove", newReq(t, "create", 1), createKV)
	if err != nil {
		t.Fatal(err)
	}
	pause := &pauseStore{Store: mem}
	other := testNode(t, pause, "other", nil)
	route, err := other.Resolve(bg, ref.Key)
	if err != nil {
		t.Fatal(err)
	}
	pause.setHook(func(op, key, phase string) bool {
		if op == "get" && phase == "before" && strings.Contains(key, "/objects/") {
			pause.setHook(nil)
			takeOver(t, writer, ref.Key)
			if err := writer.Delete(bg, ref); err != nil {
				t.Fatal(err)
			}
		}
		return false
	})
	_, err = other.Takeover(bg, route)
	var pe *Error
	if !errors.As(err, &pe) || pe.Code != CodeNotFound || pe.Route != nil {
		t.Fatalf("claimed route survived deletion: %+v", pe)
	}
}

// Interrupt the first context check after the claim, without racing a
// timer against the checksum or requiring a large fixture.
type cancelAfterClaim struct {
	context.Context
	path   string
	cancel context.CancelFunc
}

func (c cancelAfterClaim) Done() <-chan struct{} {
	if _, err := os.Lstat(c.path); os.IsNotExist(err) {
		c.cancel()
	}
	return c.Context.Done()
}

func (c cancelAfterClaim) Err() error {
	c.Done()
	return c.Context.Err()
}

func TestWarmReadCanceledAfterClaim(t *testing.T) {
	for _, mode := range []string{"retry", "damaged after cancel", "late", "restart", "advanced", "peer", "pre-canceled"} {
		t.Run(mode, func(t *testing.T) {
			mem, owner, n, ref, stable := warmStableRow(t, false)
			dir := n.cfg.CacheDir
			path := filepath.Join(n.warmDir, filepath.Base(head.EntityDir(ref.Key))+".db")
			if mode == "late" {
				readAll(t, n, ref)
				peer := warmNode(t, mem, "peer", dir, nil)
				if err := n.Close(bg); err != nil {
					t.Fatal(err)
				}
				n = peer
			}
			before, seq := n.Stats(), lastSeq(mem)
			ctx, cancel := context.WithCancel(bg)
			defer cancel()
			if mode == "pre-canceled" {
				cancel()
			}
			interrupt := cancel
			if mode == "peer" {
				// Another process parked a replacement in the meantime.
				interrupt = func() {
					cancel()
					if err := os.WriteFile(path, []byte("peer"), 0600); err != nil {
						t.Error(err)
					}
				}
			}
			_, err := n.Read(cancelAfterClaim{ctx, path, interrupt}, ref, 1, func(*View) ([]byte, error) {
				t.Fatal("canceled read called back")
				return nil, nil
			})
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("read: %v", err)
			}
			if mode == "peer" {
				if string(mustRead(t, path)) != "peer" || n.Stats().WarmEntities != 0 {
					t.Fatal("overwrote or claimed the peer's file")
				}
				return
			}
			if _, err := os.Stat(path); err != nil {
				t.Fatalf("canceled read lost warm file: %v", err)
			}
			if s := n.Stats(); s.WarmBytes != before.WarmBytes || s.CacheBytes != before.CacheBytes || s.Activations != 0 || objectGets(mem, seq) != 0 {
				t.Fatalf("canceled read changed cache or activated: %+v", s)
			}
			switch mode {
			case "restart":
				if err := n.Close(bg); err != nil {
					t.Fatal(err)
				}
				n = warmNode(t, mem, "reader", dir, nil)
			case "advanced":
				writeN(t, owner, ref, 0, 1)
				wantRows(t, n, ref, 1)
				if s := n.Stats(); s.WarmHits != 0 || s.CatchUps != 1 || s.OwnerChanges != 0 {
					t.Fatalf("retry failed to follow new head: %+v", s)
				}
				return
			case "damaged after cancel":
				if n.hasWarmHead(ref.Key, ref.Incarnation) {
					t.Fatal("interrupted claim available for unchecked attachment")
				}
				data := mustRead(t, path)
				i := bytes.Index(data, []byte(stable))
				if i < 0 {
					t.Fatal("missing row in fixture")
				}
				data[i] ^= 1
				if err := os.WriteFile(path, data, 0600); err != nil {
					t.Fatal(err)
				}
			}
			var got string
			_, err = n.Read(bg, ref, 1, func(v *View) ([]byte, error) {
				return nil, v.QueryRow(bg, "SELECT v FROM stable", nil, &got)
			})
			damage := mode == "damaged after cancel"
			if err != nil || got != stable || (objectGets(mem, seq) > 0) != damage || (n.Stats().WarmHits == 1) == damage {
				t.Fatalf("retry: %q, err=%v, GETs=%d, warm hits=%d", got, err, objectGets(mem, seq), n.Stats().WarmHits)
			}
		})
	}
}
