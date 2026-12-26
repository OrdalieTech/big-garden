package engine

import (
	"bytes"
	"errors"
	"io"
	"slices"
	"testing"

	"golang.org/x/sys/unix"
)

func TestPacedPages(t *testing.T) {
	// Model a hot page inside block 2, dirty/writeback blocks, then a short
	// final read. First block contains the file header and must be retained.
	const M, W = checksumBlock, scanWindow
	type span struct{ off, n int64 }
	kept := []span{{M, M}, {2 * M, 3 * W}, {2*M + 4*W, M - 4*W}}
	src := bytes.Repeat([]byte{7, 29, 53, 71, 91}, (7*M+8192)/5)
	for _, tc := range []struct {
		name string
		want []span
	}{
		{"clean", slices.Concat(kept, []span{{5 * M, M}, {6 * M, M}})},
		{"denied", nil},
		{"unreported", nil},
		{"failed-hint", kept[:1]},
		{"invalidated", kept},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var got []span
			seen := map[int64]int{}
			r := &scanPages{src: bytes.NewReader(src), stat: func(off, size int64) (unix.Cachestat_t, error) {
				if tc.name == "denied" {
					return unix.Cachestat_t{}, unix.ENOSYS
				}
				seen[off]++
				if off == 2*M+3*W && seen[off] == 1 {
					return unix.Cachestat_t{Cache: 1}, nil
				}
				if seen[off] == 1 || tc.name == "unreported" {
					return unix.Cachestat_t{}, nil
				}
				if tc.name == "invalidated" && off == 3*M {
					return unix.Cachestat_t{}, unix.EPERM
				}
				s := unix.Cachestat_t{Cache: 256}
				if off == 3*M {
					s.Dirty = 1
				}
				if off == 4*M {
					s.Writeback = 1
				}
				return s, nil
			}, drop: func(off, size int64) error {
				got = append(got, span{off, size})
				if tc.name == "failed-hint" {
					return unix.EINVAL
				}
				return nil
			}}
			b := make([]byte, M)
			pos := 0
			for {
				n, err := r.Read(b)
				if !bytes.Equal(b[:n], src[pos:pos+n]) {
					t.Fatal("changed bytes")
				}
				pos += n
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
			}
			if pos != len(src) || !slices.Equal(got, tc.want) {
				t.Fatalf("read %d, hints %v want %v", pos, got, tc.want)
			}
		})
	}
}
