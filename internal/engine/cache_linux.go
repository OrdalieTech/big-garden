//go:build linux

package engine

import (
	"io"
	"os"

	"golang.org/x/sys/unix"
)

const dropWindowBytes = 64 << 20

// Only hint during background copies. Overlapping ranges allow Linux to
// start flushing dirty pages, then release clean ones on the next pass.
func dropCopyWindow(f *os.File, off int64) {
	_ = unix.Fadvise(int(f.Fd()), off, dropWindowBytes, unix.FADV_DONTNEED)
}

// writeDropper asynchronously flushes and evicts sequential snapshot pages from
// the OS page cache so restoring a multi-GiB dataset does not evict hot indexes.
type writeDropper struct {
	fd      int
	pending int64 // start offset of the window currently being written back (-1 = none)
	flushed int64 // end offset already scheduled for writeback
}

func newWriteDropper(f *os.File) writeDropper {
	return writeDropper{fd: int(f.Fd()), pending: -1}
}

func (d *writeDropper) advance(written int64) {
	if written-d.flushed < dropWindowBytes {
		return
	}
	if d.pending >= 0 {
		n := d.flushed - d.pending
		_ = unix.SyncFileRange(d.fd, d.pending, n, unix.SYNC_FILE_RANGE_WAIT_BEFORE|unix.SYNC_FILE_RANGE_WRITE|unix.SYNC_FILE_RANGE_WAIT_AFTER)
		_ = unix.Fadvise(d.fd, d.pending, n, unix.FADV_DONTNEED)
	}
	n := written - d.flushed
	_ = unix.SyncFileRange(d.fd, d.flushed, n, unix.SYNC_FILE_RANGE_WRITE)
	d.pending = d.flushed
	d.flushed = written
}

func (d *writeDropper) finish(written int64) {
	if d.pending >= 0 {
		n := d.flushed - d.pending
		_ = unix.SyncFileRange(d.fd, d.pending, n, unix.SYNC_FILE_RANGE_WAIT_BEFORE|unix.SYNC_FILE_RANGE_WRITE|unix.SYNC_FILE_RANGE_WAIT_AFTER)
		_ = unix.Fadvise(d.fd, d.pending, n, unix.FADV_DONTNEED)
	}
	if written > d.flushed {
		n := written - d.flushed
		_ = unix.SyncFileRange(d.fd, d.flushed, n, unix.SYNC_FILE_RANGE_WRITE|unix.SYNC_FILE_RANGE_WAIT_AFTER)
		_ = unix.Fadvise(d.fd, d.flushed, n, unix.FADV_DONTNEED)
	}
}

// A paced verifier reads every page once. Look one MiB ahead to avoid
// counting the kernel's own readahead as pre-existing demand. Leave the
// first block and every previously resident range alone. Hints are advisory:
// a concurrent reader may have touched a previously cold range since.
const scanWindow = 64 << 10

type scanPages struct {
	src  io.Reader
	stat func(off, size int64) (unix.Cachestat_t, error)
	drop func(off, size int64) error
	off  int64
	cold [checksumBlock / scanWindow]bool
}

func pacedPages(f *os.File, src io.Reader) *scanPages {
	return &scanPages{src: src, stat: func(off, size int64) (unix.Cachestat_t, error) {
		var s unix.Cachestat_t
		err := unix.Cachestat(uint(f.Fd()), &unix.CachestatRange{Off: uint64(off), Len: uint64(size)}, &s, 0)
		return s, err
	}, drop: func(off, size int64) error {
		return unix.Fadvise(int(f.Fd()), off, size, unix.FADV_DONTNEED)
	}}
}

// A staging copy reads from a live database. Trim only full, previously
// cold ranges behind the copy. A second handle can still read them.
// Keep the first chunk and the short tail, as well as any hot window.
func copyHints(f *os.File) func(int64) {
	st, err := f.Stat()
	if err != nil || st.Size() < 2*copyChunk {
		return nil
	}
	return pacedPages(f, nil).copyProgress(st.Size())
}

func (h *scanPages) copyProgress(size int64) func(int64) {
	var cold [copyChunk / scanWindow]bool
	return func(copied int64) {
		if h.stat == nil {
			return
		}
		if !h.release(copied-copyChunk, cold[:]) || copied > size-copyChunk || !h.survey(copied, cold[:]) {
			h.stat = nil
		}
	}
}

func (r *scanPages) survey(off int64, cold []bool) bool {
	for i := range cold {
		s, err := r.stat(off+int64(i)*scanWindow, scanWindow)
		if err != nil {
			return false
		}
		cold[i] = s.Cache == 0 && s.Dirty == 0 && s.Writeback == 0
	}
	return true
}

func (r *scanPages) Read(p []byte) (int, error) {
	var next [checksumBlock / scanWindow]bool
	if r.stat == nil || len(p) != checksumBlock || !r.survey(r.off+checksumBlock, next[:]) {
		r.stat = nil
		return r.src.Read(p)
	}
	n, err := r.src.Read(p)
	if n != checksumBlock || err != nil || !r.release(r.off, r.cold[:]) {
		r.stat = nil
	}
	r.off += int64(n)
	r.cold = next
	return n, err
}

// Merge adjacent windows. Some filesystems report no cached pages even
// immediately after a read. Disable hints if the information is unreliable.
func (r *scanPages) release(startOff int64, cold []bool) bool {
	for i := 0; i < len(cold); i++ {
		if !cold[i] {
			continue
		}
		start := i
		for i+1 < len(cold) && cold[i+1] {
			i++
		}
		off, size := startOff+int64(start)*scanWindow, int64(i+1-start)*scanWindow
		now, err := r.stat(off, size)
		if err != nil || now.Cache == 0 {
			return false
		}
		if now.Dirty == 0 && now.Writeback == 0 && r.drop(off, size) != nil {
			return false
		}
	}
	return true
}
