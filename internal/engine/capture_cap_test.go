package engine

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"slices"
	"testing"

	"github.com/OrdalieTech/big-garden/internal/head"
	"github.com/superfly/ltx"
)

const growRows = `INSERT INTO t(v) SELECT randomblob(3000) FROM
	(WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM c WHERE i < ?) SELECT i FROM c)`

// Compare the encoded bytes and rolling checksum at both exact boundaries.
// A stale base must never be silently replaced by the scanned image.
func TestCaptureAtCap(t *testing.T) {
	f := newFixture(t, 2048)
	f.mutate(t, "CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB)")
	f.mutate(t, growRows, 256)
	f.publish(t, true)
	var empty bytes.Buffer
	if _, err := f.d.Capture(&empty, head.MaxDeltas, 0); err == nil || empty.Len() != 0 {
		t.Fatalf("no pending mutation: got %d bytes, error %v", empty.Len(), err)
	}
	for _, change := range []string{
		"UPDATE t SET v=randomblob(3000) WHERE id%11=0",
		"INSERT INTO t(v) SELECT v FROM t WHERE id<=37",
		"DELETE FROM t WHERE id>43",
	} {
		f.mutate(t, change)
		var db, sb bytes.Buffer
		delta, err := f.d.Delta(&db)
		if err != nil {
			t.Fatal(err)
		}
		snap, err := f.d.Snapshot(&sb)
		if err != nil {
			t.Fatal(err)
		}
		if delta.Ref.PostChecksum != snap.Ref.PostChecksum {
			t.Fatal("reference checksum mismatch")
		}
		at := 2*uint64(delta.PageCount) + 256 - uint64(delta.Pages)
		for _, c := range []struct {
			links  int
			replay uint64
			want   Object
			data   *bytes.Buffer
		}{
			{head.MaxDeltas - 1, at, delta, &db},
			{head.MaxDeltas, 0, snap, &sb},
			{0, at + 1, snap, &sb},
		} {
			var buf bytes.Buffer
			got, err := f.d.Capture(&buf, c.links, c.replay)
			if err != nil || got != c.want || !bytes.Equal(buf.Bytes(), c.data.Bytes()) {
				t.Fatalf("%s, links=%d replay=%d got %+v err=%v, want %+v", change, c.links, c.replay, got, err, c.want)
			}
		}
		for _, bad := range []head.Checksum{1, head.ChecksumFlag} {
			f.d.pub.Checksum ^= bad
			if _, err := f.d.Capture(io.Discard, head.MaxDeltas, 0); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("bad base (XOR %x) accepted: %v", bad, err)
			}
			f.d.pub.Checksum ^= bad
		}
		var out bytes.Buffer
		forced, err := f.d.Capture(&out, head.MaxDeltas, 0)
		if err != nil {
			t.Fatal(err)
		}
		cold := fixture{head: f.head, objs: [][]byte{out.Bytes()}}
		cold.head.Deltas, cold.head.Snapshot = nil, forced.Ref
		cold.head.Sequence, cold.head.PageCount, cold.head.DatabaseChecksum = forced.Ref.MaxSequence, forced.PageCount, forced.Ref.PostChecksum
		const count = "SELECT count(*) FROM t"
		if got, want := scalar(t, cold.restore(t).conn, count), scalar(t, f.d.conn, count); got != want {
			t.Fatalf("forced snapshot rows %s, want %s", got, want)
		}
		f.publish(t, false)
	}
	f.restore(t)
}

// Both paths read the same pinned SQLite image. Include discarded output
// bytes but exclude setup, network and local spool performance.
func BenchmarkCaptureAtCap(b *testing.B) {
	for _, step := range []int{1, 16} {
		f := newFixture(b, 4096)
		f.mutate(b, "CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB)")
		f.mutate(b, growRows, 1024)
		f.publish(b, true)
		f.mutate(b, "UPDATE t SET v=randomblob(3000) WHERE id%?=0", step)
		name := "dense"
		if step != 1 {
			name = "sparse"
		}
		for _, mode := range []string{"double", "single", "delta"} {
			b.Run(name+"/"+mode, func(b *testing.B) {
				b.ReportAllocs()
				var written uint64
				for b.Loop() {
					var obj Object
					var err error
					switch mode {
					case "double":
						obj, err = f.d.Delta(io.Discard)
						if err != nil {
							b.Fatal(err)
						}
						written += uint64(obj.Ref.Bytes)
						obj, err = f.d.Snapshot(io.Discard)
					case "delta":
						obj, err = f.d.Delta(io.Discard)
					default:
						obj, err = f.d.Capture(io.Discard, head.MaxDeltas, 0)
					}
					if err != nil || (obj.Ref.MinSequence == 1) != (mode != "delta") {
						b.Fatalf("capture %+v: %v", obj, err)
					}
					written += uint64(obj.Ref.Bytes)
				}
				b.ReportMetric(float64(written)/float64(b.N), "encoded-B/op")
			})
		}
	}
}

func TestXOROldPages(t *testing.T) {
	lock := ltx.LockPgno(pageSize)
	replaced := []uint32{1}
	for p := uint32(3); p <= 35; p++ {
		replaced = append(replaced, p)
	}
	for _, tc := range []struct {
		name      string
		current   uint32
		previous  uint32
		truncated []uint32
		reads     []checksumRead
	}{
		{"growth", lock + 2, lock - 1, nil, []checksumRead{{1, 1}, {3, 16}, {19, 16}, {35, 1}}},
		{"shrink", lock - 3, lock + 2, []uint32{lock - 2, lock - 1, lock + 1, lock + 2},
			[]checksumRead{{1, 1}, {3, 16}, {19, 16}, {35, 1}, {lock - 2, 2}, {lock + 1, 2}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var reads checksumPageReader
			start := ltx.ChecksumFlag | 100
			got, err := xorOldPages(&reads, start, replaced, tc.current, tc.previous)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(reads, tc.reads) {
				t.Fatalf("read ranges %v, want %v", reads, tc.reads)
			}
			want := start
			var page [pageSize]byte
			for _, p := range slices.Concat(replaced, tc.truncated) {
				binary.BigEndian.PutUint32(page[:4], p)
				want ^= ltx.ChecksumPage(p, page[:])
			}
			if got != want {
				t.Fatalf("rolling checksum %s, want %s", got, want)
			}
		})
	}
}

func TestXOROldPagesShortRead(t *testing.T) {
	f := bytes.NewReader(make([]byte, 2*pageSize-1))
	if _, err := xorOldPages(f, ltx.ChecksumFlag, []uint32{1, 2}, 2, 2); !errors.Is(err, io.EOF) {
		t.Fatalf("truncated main file: %v", err)
	}
}

type checksumRead struct {
	first, count uint32
}

type checksumPageReader []checksumRead

func (r *checksumPageReader) ReadAt(buf []byte, off int64) (int, error) {
	if off%pageSize != 0 || len(buf)%pageSize != 0 {
		return 0, errors.New("unaligned read")
	}
	first := uint32(off/pageSize) + 1
	*r = append(*r, checksumRead{first, uint32(len(buf) / pageSize)})
	clear(buf)
	for page := range slices.Chunk(buf, pageSize) {
		binary.BigEndian.PutUint32(page[:4], first)
		first++
	}
	return len(buf), nil
}
