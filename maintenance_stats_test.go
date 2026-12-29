package garden

import (
	"context"
	"testing"

	"github.com/OrdalieTech/big-garden/internal/store"
)

// Stop after reading and verifying the entire run but before storing its
// replacement. Closing a short-lived writer here wastes the reads.
type heldCompaction struct {
	store.Store
	started chan string
	proceed chan struct{}
}

func (s *heldCompaction) PutImmutable(ctx context.Context, key string, body []byte) error {
	if s.started != nil {
		s.started <- key
		select {
		case <-s.proceed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return s.Store.PutImmutable(ctx, key, body)
}

func TestPendingCompaction(t *testing.T) {
	for _, finish := range []bool{false, true} {
		t.Run(map[bool]string{false: "cancel", true: "finish"}[finish], func(t *testing.T) {
			st := newStore(t)
			held := &heldCompaction{Store: st}
			n := testNode(t, held, "writer", nil)
			l := newLedger()
			ref := mustCreate(t, n, "k", l)
			fillMaintenance(t, n, ref, false, l)
			n.wg.Wait()
			h, _ := headAt(t, st, "k")
			var bytes uint64
			for _, d := range h.Deltas[:fanout] {
				bytes += d.Bytes
			}
			held.started, held.proceed = make(chan string, 1), make(chan struct{})
			startMaintenance(n, "k")
			waitPaused(t, held.started)
			s := n.Stats()
			if s.PendingMaintenance != 1 || s.Compactions != 0 || s.CompactionInputBytes != 0 || s.CompactionReadBytes != bytes || s.ActivationBytes != 0 {
				t.Fatalf("in flight, want %d bytes: %+v", bytes, s)
			}
			if finish {
				close(held.proceed)
				n.wg.Wait()
			}
			if err := n.Close(bg); err != nil {
				t.Fatal(err)
			}
			after, _ := headAt(t, st, "k")
			s = n.Stats()
			if s.PendingMaintenance != 0 || s.CompactionReadBytes != bytes || after.Sequence != h.Sequence || after.DatabaseChecksum != h.DatabaseChecksum {
				t.Fatalf("after close: %+v", s)
			}
			if finish {
				if len(after.Deltas) != len(h.Deltas)-fanout+1 || s.Compactions != 1 || s.CompactionInputBytes != bytes || s.CompactionOutputBytes != after.Deltas[0].Bytes {
					t.Fatalf("finished: %+v", s)
				}
			} else if after.Revision != h.Revision || s.Compactions != 0 || s.CompactionInputBytes != 0 || s.CompactionOutputBytes != 0 {
				t.Fatalf("canceled: %+v", s)
			}
			l.verify(t, st, "reader")
		})
	}
}
