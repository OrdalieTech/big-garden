package garden

import (
	"bytes"
	"crypto/sha256"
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
	for _, broken := range []bool{false, true} {
		refs := []head.Ref{large, small}
		if broken {
			refs[0].SHA256[0] ^= 1
		}
		_, done, err := n.objects(bg, refs, &head.Head{}, new(atomic.Uint64), false)
		if (err != nil) != broken {
			done()
			t.Fatalf("broken=%v: %v", broken, err)
		}
		if got := n.Stats().StagingBytes; got != int64(large.Bytes) {
			t.Errorf("recovery staging %d, want %d", got, large.Bytes)
		}
		done()
		if got := n.Stats().StagingBytes; got != 0 {
			t.Fatalf("after closing spools: %d", got)
		}
	}
}
