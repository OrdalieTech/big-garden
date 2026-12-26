//go:build unix

package garden

import (
	"crypto/sha256"
	"io"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func pinPublished(t *testing.T, path string) func() {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_SH|syscall.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	digest := func() [32]byte {
		if _, err := f.Seek(0, 0); err != nil {
			t.Fatal(err)
		}
		h := sha256.New()
		if _, err := io.Copy(h, f); err != nil {
			t.Fatal(err)
		}
		return [32]byte(h.Sum(nil))
	}
	before := digest()
	return func() {
		t.Helper()
		if digest() != before {
			t.Fatal("reader's pinned image changed")
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestPinnedReplay(t *testing.T) {
	for _, mode := range []string{"stage", "in-place"} {
		t.Run(mode, func(t *testing.T) {
			w, n, ref := repeatedReader(t, 2, true)
			e, err := n.enter(bg, ref.Key, nil, nil, true)
			if err != nil {
				t.Fatal(err)
			}
			defer n.leave(e)
			initial := e.db.Path()
			before := e.db.Published()
			if mode == "in-place" {
				n.cfg.Limits.CacheBytes = e.bytes.Load() + (1 << 20)
			}
			if _, err := w.Update(bg, ref, newReq(t, "u", 1), put("n", "1")); err != nil {
				t.Fatal(err)
			}
			unpin := pinPublished(t, initial)
			err = n.syncFollower(bg, e, ref)
			unpin()
			if mode == "in-place" {
				wantCode(t, err, CodeCapacity)
				if e.db == nil || e.db.Published() != before || e.bytes.Load() != e.db.Bytes() {
					t.Fatal("lost resident image on pin")
				}
				if _, err := os.Stat(initial + ".warm.json"); err != nil {
					t.Fatal(err)
				}
			} else if err != nil || e.db.Path() == initial || n.Stats().CatchUpCopyBytes != 0 {
				t.Fatalf("expected staged image without retaining pinned file: %v", err)
			}
			if err = n.syncFollower(bg, e, ref); err != nil || e.db.Published().Sequence <= before.Sequence {
				t.Fatalf("freshness after release: %v", err)
			}
		})
	}
	t.Run("warm", func(t *testing.T) {
		_, n, ref := warmBehind(t, 2)
		paths, err := filepath.Glob(filepath.Join(n.warmDir, "*.db"))
		if err != nil || len(paths) != 1 {
			t.Fatalf("warm files %q: %v", paths, err)
		}
		unpin := pinPublished(t, paths[0])
		called := false
		_, err = n.Read(bg, ref, 1, func(*View) ([]byte, error) { called = true; return nil, nil })
		unpin()
		if called {
			t.Fatal("modified a pinned image")
		}
		wantCode(t, err, CodeCapacity)
		if st := n.Stats(); st.WarmEntities != 1 || st.StagingBytes != 0 {
			t.Fatal(st)
		}
		readAll(t, n, ref)
	})
}
