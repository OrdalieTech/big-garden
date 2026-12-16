package engine

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"io"
	"math/bits"
	"os"

	"github.com/OrdalieTech/big-garden/internal/head"
	"github.com/superfly/ltx"
	"modernc.org/sqlite"
)

// maxFrame bounds a page frame's declared compressed size: lz4's
// CompressBlockBound(4096). ltx v0.5.3 allocates the declared size before
// reading it (M0), so no frame is decoded before this bound is checked.
const maxFrame = pageSize + pageSize/255 + 16

// Restore reconstructs the image named by h into a new file at path, which
// must not exist, then opens and checks it (PROTOCOL §4 steps 4–7). objs
// holds the snapshot followed by every delta of h, in order. With from set
// (D21), path is an existing file believed to hold the image from, and objs
// holds only the last len(objs) links of h: the first one overlays from (its
// range contains from.Sequence) and the gates below are unchanged, so a file
// that is not what from says fails them. Each object's
// length, SHA-256, frame sizes, header, sequence range and checksums are
// verified against h before and while it is applied; the final page count
// and checksum must equal h's, the metadata row must match h and
// integrity_check must pass. Every validation failure wraps ErrCorrupt. pages
// holds the page frames of each restored object (snapshot, deltas, tail):
// the replay pages of PROTOCOL §6 step 7.
func Restore(ctx context.Context, drv *Driver, path string, maxPages uint32, h *head.Head, objs []io.ReaderAt, from *Image) (
	d *DB, pages []uint32, err error) {
	return restore(ctx, drv, path, maxPages, h, objs, from, false)
}

// RestoreChecked is Restore with PRAGMA integrity_check forced at any size
// (used by Import on untrusted archives).
func RestoreChecked(ctx context.Context, drv *Driver, path string, maxPages uint32, h *head.Head, objs []io.ReaderAt) (
	d *DB, pages []uint32, err error) {
	return restore(ctx, drv, path, maxPages, h, objs, nil, true)
}

// RestoreStream reconstructs the image named by h directly from streamed LTX
// readers opened one at a time, without spooling encoded LTX objects to disk.
// Each stream's exact length, SHA-256, frame bounds, header, trailer and
// rolling checksum are verified against h before the database is opened; any
// error deletes path. open returns the stream for ref (which may wrap
// ErrCorrupt on authentication failure or return a storage error).
func RestoreStream(ctx context.Context, drv *Driver, path string, maxPages uint32, h *head.Head,
	openObj func(head.Ref) (io.ReadCloser, error)) (d *DB, pages []uint32, err error) {
	refs := append([]head.Ref{h.Snapshot}, h.Deltas...)
	if h.Tail != nil {
		refs = append(refs, h.Tail.Ref())
	}
	if h.PageCount > maxPages {
		return nil, nil, errors.New("engine: head exceeds page limit")
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL|NoFollow, 0o600)
	if err != nil {
		return nil, nil, err
	}
	var img Image
	pages = make([]uint32, len(refs))
	for i, ref := range refs {
		var rc io.ReadCloser
		rc, err = openObj(ref)
		if err != nil {
			break
		}
		img, pages[i], err = applyStream(ctx, f, img, ref, rc)
		cerr := rc.Close()
		if err == nil {
			err = cerr
		}
		if err != nil {
			break
		}
	}
	if err == nil && (img != Image{h.Sequence, h.PageCount, h.DatabaseChecksum}) {
		err = fmt.Errorf("%w: restored image %+v differs from the head", ErrCorrupt, img)
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return nil, nil, errors.Join(err, removeFiles(path))
	}
	if d, err = open(ctx, drv, path, maxPages); err != nil {
		return nil, nil, errors.Join(err, removeFiles(path))
	}
	d.pub = img
	c := &DB{db: sql.OpenDB(connector{&sqlite.Driver{}, fileDSN(path, "ro")})}
	if c.conn, err = c.db.Conn(ctx); err == nil {
		err = c.check(h, false)
	}
	if err = errors.Join(err, c.close()); err != nil {
		return nil, nil, errors.Join(err, d.Discard())
	}
	return d, pages, nil
}

func restore(ctx context.Context, drv *Driver, path string, maxPages uint32, h *head.Head, objs []io.ReaderAt, from *Image, fullCheck bool) (
	d *DB, pages []uint32, err error) {
	refs := append([]head.Ref{h.Snapshot}, h.Deltas...)
	if h.Tail != nil {
		refs = append(refs, h.Tail.Ref())
	}
	flag, img := os.O_CREATE|os.O_EXCL, Image{}
	if from != nil {
		flag, img, refs = 0, *from, refs[len(refs)-min(len(objs), len(refs)):]
	}
	if len(objs) != len(refs) || h.PageCount > maxPages {
		return nil, nil, errors.New("engine: objects do not match the head or exceed the page limit")
	}
	f, err := os.OpenFile(path, os.O_RDWR|flag|NoFollow, 0o600)
	if err != nil {
		return nil, nil, err
	}
	pages = make([]uint32, len(refs))
	for i, ref := range refs {
		if img, pages[i], err = apply(ctx, f, img, ref, objs[i], i == 0 && from != nil); err != nil {
			break
		}
	}
	// On a cold restore (from == nil), apply created the file from scratch and
	// hashed every page it wrote, so img.Checksum already covers the whole file.
	// A warm file (from != nil) is an untrusted local hint and must pass a full
	// file scan against head.DatabaseChecksum.
	full := img
	if err == nil && from != nil {
		full, err = fileImage(f, img.Sequence)
	}
	if err == nil && (img != Image{h.Sequence, h.PageCount, h.DatabaseChecksum} || full != img) {
		err = fmt.Errorf("%w: restored image %+v (file %+v) differs from the head", ErrCorrupt, img, full)
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return nil, nil, errors.Join(err, removeFiles(path))
	}
	if d, err = open(ctx, drv, path, maxPages); err != nil {
		return nil, nil, errors.Join(err, removeFiles(path))
	}
	d.pub = img
	// integrity_check connects every virtual table whose module is
	// registered: it runs on a second connection, from a driver without the
	// Node's extensions, so activation never runs caller code.
	c := &DB{db: sql.OpenDB(connector{&sqlite.Driver{}, fileDSN(path, "ro")})}
	if c.conn, err = c.db.Conn(ctx); err == nil {
		err = c.check(h, fullCheck)
	}
	if err = errors.Join(err, c.close()); err != nil {
		return nil, nil, errors.Join(err, d.Discard())
	}
	return d, pages, nil
}

// OpenWarm opens an existing warm-tier database file for read-only follower
// serving without scanning the whole file for a checksum. It verifies the
// file size and _state_meta row against h; any mismatch deletes path.
func OpenWarm(ctx context.Context, drv *Driver, path string, maxPages uint32, h *head.Head) (*DB, error) {
	if h.PageCount > maxPages {
		return nil, errors.New("engine: head exceeds page limit")
	}
	st, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() || st.Size() != int64(h.PageCount)*pageSize {
		removeFiles(path)
		return nil, fmt.Errorf("%w: warm file size %d differs from head page count %d", ErrCorrupt, st.Size(), h.PageCount)
	}
	d, err := open(ctx, drv, path, maxPages)
	if err != nil {
		removeFiles(path)
		return nil, err
	}
	m, err := d.Meta()
	if err == nil && (m.Namespace != h.Namespace || m.Key != h.Key || m.Incarnation != h.Incarnation ||
		m.Schema != h.Schema || m.Sequence != h.Sequence) {
		err = fmt.Errorf("%w: _state_meta does not match warm head", ErrCorrupt)
	}
	if err != nil {
		return nil, errors.Join(err, d.Discard())
	}
	d.pub = Image{Sequence: h.Sequence, PageCount: h.PageCount, Checksum: h.DatabaseChecksum}
	return d, nil
}

// Verify runs the cold-restore gate (full-file checksum, _state_meta,
// schema check and integrity_check up to 256 MiB) on an already-open DB.
func (d *DB) Verify(ctx context.Context, h *head.Head, mibPerSecond int) error {
	full, err := scanImage(ctx, d.main, h.Sequence, mibPerSecond)
	if err != nil {
		return err
	}
	if full != (Image{h.Sequence, h.PageCount, h.DatabaseChecksum}) {
		return fmt.Errorf("%w: file image %+v differs from the head", ErrCorrupt, full)
	}
	c := &DB{db: sql.OpenDB(connector{&sqlite.Driver{}, fileDSN(d.path, "ro")})}
	if c.conn, err = c.db.Conn(ctx); err == nil {
		err = c.check(h, false)
	}
	return errors.Join(err, c.close())
}

// CheckObjects verifies each object's length, SHA-256 and LTX frame bounds
// against its reference without touching any database file.
func CheckObjects(refs []head.Ref, objs []io.ReaderAt) error {
	if len(refs) != len(objs) {
		return errors.New("engine: object count differs from refs")
	}
	for i, ref := range refs {
		if err := checkObject(objs[i], ref); err != nil {
			return err
		}
	}
	return nil
}

// CatchUp applies the delta suffix refs/objs directly onto d's already-verified
// resident file, updating its rolling checksum incrementally without scanning
// unchanged pages. On any error the file is removed and d is unusable.
func (d *DB) CatchUp(ctx context.Context, maxPages uint32, h *head.Head, refs []head.Ref, objs []io.ReaderAt) ([]uint32, error) {
	if len(refs) == 0 || len(refs) != len(objs) || h.PageCount > maxPages {
		return nil, errors.New("engine: invalid catch-up objects or page limit")
	}
	path, drv, img := d.path, d.drv, d.pub
	if err := d.close(); err != nil {
		removeFiles(path)
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_RDWR|NoFollow, 0o600)
	if err != nil {
		removeFiles(path)
		return nil, err
	}
	pages := make([]uint32, len(refs))
	for i, ref := range refs {
		if img, pages[i], err = apply(ctx, f, img, ref, objs[i], i == 0); err != nil {
			break
		}
	}
	if err == nil && (img != Image{h.Sequence, h.PageCount, h.DatabaseChecksum}) {
		err = fmt.Errorf("%w: caught-up image %+v differs from the head", ErrCorrupt, img)
	}
	if err = errors.Join(err, f.Close()); err != nil {
		removeFiles(path)
		return nil, err
	}
	reopened, err := open(ctx, drv, path, maxPages)
	if err != nil {
		removeFiles(path)
		return nil, err
	}
	m, err := reopened.Meta()
	if err == nil && (m.Namespace != h.Namespace || m.Key != h.Key || m.Incarnation != h.Incarnation ||
		m.Schema != h.Schema || m.Sequence != h.Sequence) {
		err = fmt.Errorf("%w: _state_meta does not match the head after catch-up", ErrCorrupt)
	}
	if err != nil {
		reopened.Discard()
		return nil, err
	}
	reopened.pub = img
	d.db, d.conn, d.main, d.pub = reopened.db, reopened.conn, reopened.main, reopened.pub
	return pages, nil
}

// CatchUpCopy stages a copy of d's settled read-only file at stagePath and
// applies the delta suffix refs/objs onto the copy without closing or mutating
// d, so concurrent ReadConcurrent callers on d stay unblocked. On any error
// stagePath is removed and d remains intact.
func (d *DB) CatchUpCopy(ctx context.Context, stagePath string, maxPages uint32, h *head.Head, refs []head.Ref, objs []io.ReaderAt) (*DB, []uint32, error) {
	if len(refs) == 0 || len(refs) != len(objs) || h.PageCount > maxPages {
		return nil, nil, errors.New("engine: invalid catch-up objects or page limit")
	}
	src, err := os.OpenFile(d.path, os.O_RDONLY|NoFollow, 0)
	if err != nil {
		return nil, nil, err
	}
	dst, err := os.OpenFile(stagePath, os.O_RDWR|os.O_CREATE|os.O_EXCL|NoFollow, 0o600)
	if err != nil {
		src.Close()
		return nil, nil, err
	}
	err = copyFileCtx(ctx, dst, src)
	err = errors.Join(err, src.Close())
	img := d.pub
	pages := make([]uint32, len(refs))
	if err == nil {
		for i, ref := range refs {
			if img, pages[i], err = apply(ctx, dst, img, ref, objs[i], i == 0); err != nil {
				break
			}
		}
	}
	if err == nil && (img != Image{h.Sequence, h.PageCount, h.DatabaseChecksum}) {
		err = fmt.Errorf("%w: caught-up image %+v differs from the head", ErrCorrupt, img)
	}
	if err = errors.Join(err, dst.Close()); err != nil {
		removeFiles(stagePath)
		return nil, nil, err
	}
	reopened, err := open(ctx, d.drv, stagePath, maxPages)
	if err != nil {
		removeFiles(stagePath)
		return nil, nil, err
	}
	m, err := reopened.Meta()
	if err == nil && (m.Namespace != h.Namespace || m.Key != h.Key || m.Incarnation != h.Incarnation ||
		m.Schema != h.Schema || m.Sequence != h.Sequence) {
		err = fmt.Errorf("%w: _state_meta does not match the head after catch-up", ErrCorrupt)
	}
	if err != nil {
		reopened.Discard()
		return nil, nil, err
	}
	reopened.pub = img
	return reopened, pages, nil
}

// copyFileCtx copies src into dst in 32 MiB chunks (allowing kernel
// copy_file_range while honoring ctx cancellation between chunks).
func copyFileCtx(ctx context.Context, dst, src *os.File) error {
	const chunk = 32 << 20
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		_, err := io.CopyN(dst, src, chunk)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

// Rebase rewrites the identity in the metadata row of an imported image
// (PROTOCOL §11 Import step 3); the caller's next Mutate then commits the
// import receipt at the following sequence.
func (d *DB) Rebase(ns head.ID, key string, inc head.ID) error {
	return d.inTx(func() error {
		var files int
		err := d.conn.QueryRowContext(context.Background(), "SELECT count(*) FROM sqlite_schema WHERE name = '_state_blobs'").Scan(&files)
		if err == nil && files > 0 { // the imported blobs are uploaded at epoch 0, before genesis (D33)
			err = d.exec("UPDATE _state_blobs SET object = '0000000000000000' || substr(object, 17) WHERE object IS NOT NULL")
		}
		return errors.Join(err, d.exec("UPDATE _state_meta SET namespace = ?, key = ?, incarnation = ?", ns[:], key, inc[:]))
	})
}

// check verifies the metadata row against h and the schema's use of
// reserved names, and runs integrity_check for databases up to 256 MiB or
// when fullCheck is forced (Import).
func (d *DB) check(h *head.Head, fullCheck bool) error {
	m, err := d.Meta()
	if err != nil {
		return err
	}
	if m.Namespace != h.Namespace || m.Key != h.Key || m.Incarnation != h.Incarnation || m.Schema != h.Schema || m.Sequence != h.Sequence {
		return fmt.Errorf("%w: _state_meta does not match the head", ErrCorrupt)
	}
	if err := d.schemaOwned(); err != nil { // an image the library never publishes (an import)
		return fmt.Errorf("%w: %v", ErrCorrupt, err)
	}
	for i, name := range []string{"_state_meta", "_state_receipts"} { // another layout of the library's tables
		var sql string
		if err := d.conn.QueryRowContext(context.Background(), "SELECT sql FROM sqlite_schema WHERE name = ?", name).Scan(&sql); err != nil || sql != reservedSQL[i] {
			return fmt.Errorf("%w: %s is not the format 1 table", ErrCorrupt, name)
		}
	}
	var files string // optional (D33)
	switch err := d.conn.QueryRowContext(context.Background(), "SELECT sql FROM sqlite_schema WHERE name = '_state_blobs'").Scan(&files); {
	case err == sql.ErrNoRows:
	case err != nil || files != filesSQL:
		return fmt.Errorf("%w: _state_blobs is not the format 1 table", ErrCorrupt)
	}
	if fullCheck || h.PageCount <= 65536 {
		var res string
		if err := d.conn.QueryRowContext(context.Background(), "PRAGMA integrity_check(1)").Scan(&res); err != nil {
			return err
		}
		if res != "ok" {
			return fmt.Errorf("%w: integrity_check: %.200s", ErrCorrupt, res)
		}
	}
	return nil
}

// apply applies one verified object to the image in f: a snapshot onto an
// empty file, a delta onto img. It updates the rolling checksum from the old
// contents of the pages it replaces or truncates and returns the new image
// and the number of page frames the object carried. An overlay delta [a..b]
// applies onto an image at any s in [a-1, b-1]: it carries the final content
// of every page written in [a..b] and every page it grows by, so the result
// is the image at b (D21).
func apply(ctx context.Context, f *os.File, img Image, ref head.Ref, r io.ReaderAt, overlay bool) (Image, uint32, error) {
	dec, err := openObject(r, ref)
	if err != nil {
		return img, 0, err
	}
	return applyDecoder(ctx, f, img, ref, dec, overlay)
}

func applyStream(ctx context.Context, f *os.File, img Image, ref head.Ref, r io.Reader) (Image, uint32, error) {
	if ref.Bytes > head.MaxObjectBytes {
		return img, 0, fmt.Errorf("%w: object of %d bytes", ErrCorrupt, ref.Bytes)
	}
	sg := newStreamGuard(r, ref.Bytes)
	dec := ltx.NewDecoder(sg)
	dec.SetRetainPageIndex(false)
	if err := dec.DecodeHeader(); err != nil {
		return img, 0, sg.classify(err)
	}
	if hd := dec.Header(); hd.NoChecksum() || hd.PageSize != pageSize || hd.Commit == 0 || hd.Commit > head.MaxPages ||
		uint64(hd.MinTXID) != ref.MinSequence || uint64(hd.MaxTXID) != ref.MaxSequence ||
		head.Checksum(hd.PreApplyChecksum) != ref.PreChecksum {
		return img, 0, fmt.Errorf("%w: LTX header %+v does not match its reference", ErrCorrupt, hd)
	}
	next, carried, err := applyDecoder(ctx, f, img, ref, dec, false)
	if err != nil {
		if sg.srcErr != nil {
			return img, 0, sg.srcErr
		}
		return img, 0, err
	}
	if err := sg.verify(ref); err != nil {
		return img, 0, err
	}
	return next, carried, nil
}

func applyDecoder(ctx context.Context, f *os.File, img Image, ref head.Ref, dec *ltx.Decoder, overlay bool) (Image, uint32, error) {
	snapshot, hd := ref.MinSequence == 1, dec.Header()
	follows := ref.MinSequence == img.Sequence+1 && ref.PreChecksum == img.Checksum
	if overlay {
		follows = ref.MinSequence <= img.Sequence+1 && img.Sequence < ref.MaxSequence
	}
	if snapshot != (img == Image{}) || (!snapshot && !follows) {
		return img, 0, fmt.Errorf("%w: object %d..%d does not follow image at %d", ErrCorrupt, ref.MinSequence, ref.MaxSequence, img.Sequence)
	}
	sum, count := ltx.Checksum(img.Checksum), img.PageCount
	var ph ltx.PageHeader
	data, old := make([]byte, pageSize), make([]byte, pageSize)
	prev, grown, carried := uint32(0), uint32(0), uint32(0)
	dropCache := snapshot && int64(hd.Commit)*pageSize > dropWindowBytes
	var dropper writeDropper
	if dropCache {
		dropper = newWriteDropper(f)
	}
	for {
		err := dec.DecodePage(&ph, data)
		if err == io.EOF {
			break
		}
		if err != nil { // the bytes matched their SHA-256: what fails to decode is corrupt
			err = fmt.Errorf("%w: %v", ErrCorrupt, err)
		} else {
			err = ctx.Err()
		}
		if snapshot && prev+1 == ltx.LockPgno(pageSize) {
			prev++ // the lock page is never encoded
		}
		if err == nil && (ph.Pgno <= prev || ph.Pgno > hd.Commit || (snapshot && ph.Pgno != prev+1)) {
			err = fmt.Errorf("%w: page %d after %d (commit %d)", ErrCorrupt, ph.Pgno, prev, hd.Commit)
		}
		if err == nil && ph.Pgno <= count {
			err = xorPage(&sum, f, ph.Pgno, old)
		}
		if err == nil {
			_, err = f.WriteAt(data, int64(ph.Pgno-1)*pageSize)
		}
		if err != nil {
			return img, 0, err
		}
		sum ^= ltx.ChecksumPage(ph.Pgno, data)
		prev, carried = ph.Pgno, carried+1
		if ph.Pgno > count {
			grown++
		}
		if dropCache {
			dropper.advance(int64(ph.Pgno) * pageSize)
		}
	}
	if dropCache {
		dropper.finish(int64(hd.Commit) * pageSize)
	}
	if lock := ltx.LockPgno(pageSize); count < lock && lock <= hd.Commit {
		grown++
	}
	if hd.Commit > count && grown != hd.Commit-count {
		return img, 0, fmt.Errorf("%w: object grows to %d pages but carries %d of %d new pages", ErrCorrupt, hd.Commit, grown, hd.Commit-count)
	}
	for p := hd.Commit + 1; p <= count; p++ {
		if p == ltx.LockPgno(pageSize) {
			continue
		}
		if err := xorPage(&sum, f, p, old); err != nil {
			return img, 0, err
		}
	}
	if err := f.Truncate(int64(hd.Commit) * pageSize); err != nil {
		return img, 0, err
	}
	if err := dec.Close(); err != nil {
		return img, 0, fmt.Errorf("%w: %v", ErrCorrupt, err)
	}
	post := head.Checksum(ltx.ChecksumFlag | sum)
	if t := dec.Trailer(); head.Checksum(t.PostApplyChecksum) != post || post != ref.PostChecksum {
		return img, 0, fmt.Errorf("%w: post-apply checksum %s, computed %s, head %s", ErrCorrupt, t.PostApplyChecksum, ltx.Checksum(post), ltx.Checksum(ref.PostChecksum))
	}
	return Image{ref.MaxSequence, hd.Commit, post}, carried, nil
}

// streamGuard validates an LTX v3 stream incrementally before handing page
// frames to ltx.Decoder: it bounds every frame size to maxFrame, bounds total
// bytes to limit, and hashes every byte read for SHA-256 verification.
type streamGuard struct {
	br     *bufio.Reader
	h      hash.Hash
	n      int64
	limit  int64
	srcErr error // first non-EOF error from the underlying stream
	stage  int   // 0: header, 1: frames, 2: trailer
	frames int
	buf    []byte
	off    int
}

func newStreamGuard(r io.Reader, limit uint64) *streamGuard {
	sg := &streamGuard{h: sha256.New(), limit: int64(limit)}
	sg.br = bufio.NewReaderSize(&guardSrc{r: r, sg: sg}, 64<<10)
	return sg
}

type guardSrc struct {
	r  io.Reader
	sg *streamGuard
}

func (g *guardSrc) Read(p []byte) (int, error) {
	rem := g.sg.limit + 1 - g.sg.n
	if rem <= 0 {
		return 0, io.EOF
	}
	if int64(len(p)) > rem {
		p = p[:rem]
	}
	n, err := g.r.Read(p)
	if n > 0 {
		g.sg.h.Write(p[:n])
		g.sg.n += int64(n)
	}
	if err != nil && err != io.EOF && g.sg.srcErr == nil {
		g.sg.srcErr = err
	}
	return n, err
}

func (sg *streamGuard) Read(p []byte) (int, error) {
	if sg.off < len(sg.buf) {
		n := copy(p, sg.buf[sg.off:])
		sg.off += n
		return n, nil
	}
	if sg.stage == 2 {
		return sg.br.Read(p)
	}
	if err := sg.fill(); err != nil {
		return 0, err
	}
	n := copy(p, sg.buf[sg.off:])
	sg.off += n
	return n, nil
}

func (sg *streamGuard) fill() error {
	sg.off = 0
	if sg.stage == 0 {
		sg.buf = growBuf(sg.buf, ltx.HeaderSize)
		if _, err := io.ReadFull(sg.br, sg.buf); err != nil {
			return err
		}
		var hd ltx.Header
		if err := hd.UnmarshalBinary(sg.buf); err != nil {
			return fmt.Errorf("%w: %v", ErrCorrupt, err)
		}
		sg.stage = 1
		return nil
	}
	var hdr [ltx.PageHeaderSize]byte
	if _, err := io.ReadFull(sg.br, hdr[:]); err != nil {
		return err
	}
	var zero [ltx.PageHeaderSize]byte
	if hdr == zero {
		sg.buf = append(sg.buf[:0], hdr[:]...)
		sg.stage = 2
		return nil
	}
	if sg.frames >= head.MaxPages || binary.BigEndian.Uint16(hdr[4:]) != ltx.PageHeaderFlagSize {
		return fmt.Errorf("%w: unexpected page frame %d", ErrCorrupt, sg.frames)
	}
	var sz [4]byte
	if _, err := io.ReadFull(sg.br, sz[:]); err != nil {
		return err
	}
	size := binary.BigEndian.Uint32(sz[:])
	if size == 0 || size > maxFrame {
		return fmt.Errorf("%w: page frame of %d bytes", ErrCorrupt, size)
	}
	sg.frames++
	sg.buf = growBuf(sg.buf, ltx.PageHeaderSize+4+int(size))
	copy(sg.buf, hdr[:])
	copy(sg.buf[ltx.PageHeaderSize:], sz[:])
	if _, err := io.ReadFull(sg.br, sg.buf[ltx.PageHeaderSize+4:]); err != nil {
		return err
	}
	return nil
}

func growBuf(b []byte, n int) []byte {
	if cap(b) < n {
		return make([]byte, n)
	}
	return b[:n]
}

func (sg *streamGuard) classify(err error) error {
	if sg.srcErr != nil {
		return sg.srcErr
	}
	if errors.Is(err, ErrCorrupt) {
		return err
	}
	return fmt.Errorf("%w: %v", ErrCorrupt, err)
}

func (sg *streamGuard) verify(ref head.Ref) error {
	if _, err := io.Copy(io.Discard, sg.br); err != nil {
		return sg.classify(err)
	}
	if sg.srcErr != nil {
		return sg.srcErr
	}
	if uint64(sg.n) != ref.Bytes || !bytes.Equal(sg.h.Sum(nil), ref.SHA256[:]) {
		return fmt.Errorf("%w: object length or SHA-256 differs from its reference", ErrCorrupt)
	}
	return nil
}

// openObject verifies r against ref (checkObject), then decodes its LTX
// header and checks it against ref. Callers only stream the pages, so the
// decoder does not retain the page index (Close still validates it).
func openObject(r io.ReaderAt, ref head.Ref) (*ltx.Decoder, error) {
	if err := checkObject(r, ref); err != nil {
		return nil, err
	}
	dec := ltx.NewDecoder(io.NewSectionReader(r, 0, int64(ref.Bytes)))
	dec.SetRetainPageIndex(false)
	if err := dec.DecodeHeader(); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCorrupt, err)
	}
	if hd := dec.Header(); hd.NoChecksum() || hd.PageSize != pageSize || hd.Commit == 0 || hd.Commit > head.MaxPages ||
		uint64(hd.MinTXID) != ref.MinSequence || uint64(hd.MaxTXID) != ref.MaxSequence ||
		head.Checksum(hd.PreApplyChecksum) != ref.PreChecksum {
		return nil, fmt.Errorf("%w: LTX header %+v does not match its reference", ErrCorrupt, hd)
	}
	return dec, nil
}

// checkObject verifies r's exact length and SHA-256 against ref and bounds
// every page frame's declared size, in one streaming pass that allocates
// nothing proportional to declared sizes.
func checkObject(r io.ReaderAt, ref head.Ref) error {
	if ref.Bytes > head.MaxObjectBytes {
		return fmt.Errorf("%w: object of %d bytes", ErrCorrupt, ref.Bytes)
	}
	hw := hashWriter{w: io.Discard, h: sha256.New()}
	br := bufio.NewReader(io.TeeReader(io.NewSectionReader(r, 0, int64(ref.Bytes)+1), &hw))
	err := frames(br)
	if err == nil {
		_, err = io.Copy(io.Discard, br)
	}
	if err != nil {
		return fmt.Errorf("%w: %v", ErrCorrupt, err)
	}
	if uint64(hw.n) != ref.Bytes || !bytes.Equal(hw.h.Sum(nil), ref.SHA256[:]) {
		return fmt.Errorf("%w: object length or SHA-256 differs from its reference", ErrCorrupt)
	}
	return nil
}

// frames walks the header and page frames of an LTX v3 stream, requiring
// block-format frames whose sizes are within maxFrame.
func frames(br *bufio.Reader) error {
	var zero [ltx.PageHeaderSize]byte
	b := make([]byte, ltx.HeaderSize)
	if _, err := io.ReadFull(br, b); err != nil {
		return err
	}
	var hd ltx.Header
	if err := hd.UnmarshalBinary(b); err != nil {
		return err
	}
	for n := 0; ; n++ {
		if _, err := io.ReadFull(br, b[:ltx.PageHeaderSize]); err != nil {
			return err
		}
		if bytes.Equal(b[:ltx.PageHeaderSize], zero[:]) {
			return nil
		}
		if n >= head.MaxPages || binary.BigEndian.Uint16(b[4:]) != ltx.PageHeaderFlagSize {
			return fmt.Errorf("unexpected page frame %d", n)
		}
		if _, err := io.ReadFull(br, b[:4]); err != nil {
			return err
		}
		size := binary.BigEndian.Uint32(b[:4])
		if size == 0 || size > maxFrame {
			return fmt.Errorf("page frame of %d bytes", size)
		}
		if _, err := br.Discard(int(size)); err != nil {
			return err
		}
	}
}

// Compact merges a contiguous run of objects into one with the pinned ltx
// compactor (AllowNonContiguousTXIDs=false), after verifying every input's
// length, SHA-256, frames, header and trailer against its reference and the
// whole chain: contiguous sequences and pre-checksum = previous post-checksum
// (the compactor checks neither). Readers are bounded by their reference's
// length and stop on ctx. A run starting with a snapshot yields a snapshot.
func Compact(ctx context.Context, w io.Writer, refs []head.Ref, objs []io.ReaderAt) (Object, error) {
	if len(refs) < 2 || len(objs) != len(refs) {
		return Object{}, errors.New("engine: compaction needs two or more objects")
	}
	var used []uint64 // pages carried by any input, a bit each
	var commit uint32
	inputs := make([]io.Reader, len(refs))
	for i, ref := range refs {
		if i > 0 && (ref.MinSequence != refs[i-1].MaxSequence+1 || ref.PreChecksum != refs[i-1].PostChecksum) {
			return Object{}, fmt.Errorf("%w: objects %d and %d are not a chain", ErrCorrupt, i-1, i)
		}
		dec, err := openObject(objs[i], ref)
		if err != nil {
			return Object{}, err
		}
		var ph ltx.PageHeader
		data := make([]byte, pageSize)
		for {
			err := dec.DecodePage(&ph, data)
			if err == io.EOF {
				break
			}
			if err == nil {
				err = ctx.Err()
			}
			if err == nil && ph.Pgno > dec.Header().Commit {
				err = fmt.Errorf("%w: page %d beyond commit", ErrCorrupt, ph.Pgno)
			}
			if err != nil {
				return Object{}, err
			}
			if w := int(ph.Pgno / 64); w >= len(used) {
				used = append(used, make([]uint64, w+1-len(used))...)
			}
			used[ph.Pgno/64] |= 1 << (ph.Pgno % 64)
		}
		if err := dec.Close(); err != nil {
			return Object{}, fmt.Errorf("%w: %v", ErrCorrupt, err)
		}
		if head.Checksum(dec.Trailer().PostApplyChecksum) != ref.PostChecksum {
			return Object{}, fmt.Errorf("%w: object %d trailer differs from its reference", ErrCorrupt, i)
		}
		commit = dec.Header().Commit
		inputs[i] = ctxReader{ctx, io.NewSectionReader(objs[i], 0, int64(ref.Bytes))}
	}
	out := hashWriter{w: w, h: sha256.New()}
	bw := bufio.NewWriterSize(&out, 64<<10)
	c, err := ltx.NewCompactor(bw, inputs)
	if err != nil {
		return Object{}, err
	}
	c.AllowNonContiguousTXIDs = false
	if err := c.Compact(ctx); err != nil {
		return Object{}, err
	}
	if err := bw.Flush(); err != nil {
		return Object{}, err
	}
	first, last := refs[0], refs[len(refs)-1]
	hd, tr := c.Header(), c.Trailer()
	if uint64(hd.MinTXID) != first.MinSequence || uint64(hd.MaxTXID) != last.MaxSequence || hd.Commit != commit ||
		head.Checksum(hd.PreApplyChecksum) != first.PreChecksum || head.Checksum(tr.PostApplyChecksum) != last.PostChecksum {
		return Object{}, fmt.Errorf("%w: compacted object does not span its inputs", ErrCorrupt)
	}
	o := Object{Ref: head.Ref{MinSequence: first.MinSequence, MaxSequence: last.MaxSequence, PreChecksum: first.PreChecksum,
		PostChecksum: last.PostChecksum, Bytes: uint64(out.n)}, PageCount: commit}
	copy(o.Ref.SHA256[:], out.h.Sum(nil))
	lastWord := int(commit / 64)
	for i := 0; i <= lastWord && i < len(used); i++ {
		w := used[i]
		if i == 0 {
			w &^= 1 // page numbers start at 1
		}
		if i == lastWord {
			rem := commit%64 + 1
			if rem < 64 {
				w &= (uint64(1) << rem) - 1
			}
		}
		o.Pages += uint32(bits.OnesCount64(w))
	}
	return o, nil
}

// ctxReader stops reading once ctx is done: the compactor's page loop does
// not check its context.
type ctxReader struct {
	ctx context.Context
	r   io.Reader
}

func (c ctxReader) Read(b []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(b)
}
