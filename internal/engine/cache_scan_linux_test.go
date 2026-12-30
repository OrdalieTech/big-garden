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

func TestCopyHints(t *testing.T) {
	// Only full source chunks are surveyed. A resident 64 KiB window is
	// protected even if the neighbouring pages are evicted before release.
	const c, w = copyChunk, scanWindow
	type span struct{ off, n int64 }
	for _, tc := range []struct {
		name string
		want []span
	}{
		{"clean", []span{{c, 3 * w}, {c + 4*w, c - 4*w}, {2 * c, c}}},
		{"resident", nil},
		{"dirty", []span{{c, 3 * w}, {2 * c, c}}},
		{"failed-survey", nil},
		{"no-report", nil},
		{"denied", []span{{c, 3 * w}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var reads int
			var got []span
			h := scanPages{stat: func(off, n int64) (unix.Cachestat_t, error) {
				reads++
				if off < c || off+n > 3*c {
					t.Fatalf("measured header or short tail at %d", off)
				}
				if n == w {
					if off == c+3*w || tc.name == "resident" {
						return unix.Cachestat_t{Cache: 1}, nil
					}
					if off == c+13*w && tc.name == "failed-survey" {
						return unix.Cachestat_t{}, unix.ENOSYS
					}
					return unix.Cachestat_t{}, nil
				}
				if tc.name == "no-report" {
					return unix.Cachestat_t{}, nil
				}
				if off == c+4*w && tc.name == "dirty" {
					return unix.Cachestat_t{Cache: 1, Writeback: 1}, nil
				}
				return unix.Cachestat_t{Cache: 1}, nil
			}, drop: func(off, n int64) error {
				got = append(got, span{off, n})
				if tc.name == "denied" {
					return unix.EPERM
				}
				return nil
			}}
			progress := h.copyProgress(3*c + 4096)
			progress(c)
			if reads == 0 || len(got) != 0 {
				t.Fatal("expected survey only")
			}
			progress(2 * c)
			progress(3 * c)
			if !slices.Equal(got, tc.want) {
				t.Fatalf("hints %v want %v", got, tc.want)
			}
		})
	}
}
