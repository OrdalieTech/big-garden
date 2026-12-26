package garden

import (
	"bytes"
	"crypto/sha256"
	"os"
	"sync/atomic"
	"testing"

	"github.com/OrdalieTech/big-garden/internal/head"
	"github.com/OrdalieTech/big-garden/internal/storetest"
)

func TestRecoverySpoolBudget(t *testing.T) {
	n := testNode(t, storetest.NewMem(), "reader", nil)
	data := random(spoolMemory + 1)
	large := head.Ref{Key: "recovery/large", Bytes: uint64(len(data)), SHA256: sha256.Sum256(data)}
	small := head.Ref{Key: "recovery/small", Bytes: 128, SHA256: sha256.Sum256(data[:128])}
	for _, r := range []head.Ref{large, small} {
		if err := n.st.PutFile(bg, r.Key, bytes.NewReader(data[:r.Bytes]), int64(r.Bytes), r.SHA256); err != nil {
			t.Fatal(err)
		}
	}
	// While the first spool is held there is no room for a second one.
	// Refuse before the GET, including on an integrity error above it.
	n.cfg.Limits.CacheBytes = int64(large.Bytes)
	for _, broken := range []bool{false, true} {
		refs := []head.Ref{large, small}
		if broken {
			refs[0].SHA256[0] ^= 1
		}
		objs, done, err := n.objects(bg, refs, &head.Head{}, new(atomic.Uint64), false)
		if (err != nil) != broken {
			done()
			t.Fatalf("broken=%v: %v", broken, err)
		}
		if got := n.Stats().StagingBytes; got != int64(large.Bytes) {
			t.Errorf("recovery staging %d, want %d", got, large.Bytes)
		}
		if !broken {
			f, ok := objs[0].(*os.File)
			if !ok {
				t.Fatal("expected a disk spool")
			}
			if _, err := os.Stat(f.Name()); !os.IsNotExist(err) {
				t.Fatalf("spool still has a directory entry: %v", err)
			}
		}
		var downloads atomic.Uint64
		_, release, blocked := n.objects(bg, refs[:1], &head.Head{}, &downloads, false)
		release()
		if blocked != errNoSpoolRoom || downloads.Load() != 0 || n.Stats().StagingBytes != int64(large.Bytes) {
			t.Fatalf("admitted excess download: %v, %d bytes", blocked, downloads.Load())
		}
		done()
		if got := n.Stats().StagingBytes; got != 0 {
			t.Fatalf("after closing spools: %d", got)
		}
	}
}
