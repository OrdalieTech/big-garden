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
	"reflect"
	"runtime"
	"slices"

	"github.com/OrdalieTech/big-garden/internal/head"
	"github.com/superfly/ltx"
	"modernc.org/sqlite"
)

// maxFrame bounds a page frame's declared compressed size: lz4's
// CompressBlockBound(4096). ltx v0.5.3 allocates the declared size before
// reading it (M0), so no frame is decoded before this bound is checked.
const maxFrame = pageSize + pageSize/255 + 16

// ErrWarmInterrupted leaves the unchanged file at path for the caller.
// Its checksum matched the head, but SQLite has not checked it.
var ErrWarmInterrupted = errors.New("engine: interrupted before warm open")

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
	grow func(uint32) error, openObj func(head.Ref) (io.ReadCloser, error)) (d *DB, pages []uint32, err error) {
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
		img, pages[i], err = applyStream(ctx, f, img, ref, rc, grow)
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
	f, err := openTarget(path, flag, from != nil && len(refs) > 0)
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
	if from != nil && len(refs) == 0 && ctx.Err() != nil {
		return nil, nil, errors.Join(ErrWarmInterrupted, ctx.Err())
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
func (d *DB) Verify(ctx context.Context, h *head.Head, pace *ChecksumPace) error {
	full, err := scanImage(ctx, d.main, h.Sequence, pace)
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

// Suffix binds each checked reference and intermediate commit to its spool.
// A reader may change underneath us. Never install a replay without verifying
// the consumed bytes again, and never write past the reserved commit.
type Suffix struct {
	peak    uint32
	refs    []head.Ref
	objs    []io.ReaderAt
	commits []uint32
}

func (s Suffix) Peak() uint32 { return s.peak }

// CheckObjects verifies length, SHA-256, header and frame bounds before staging.
func CheckObjects(refs []head.Ref, objs []io.ReaderAt) (Suffix, error) {
	if len(refs) != len(objs) {
		return Suffix{}, errors.New("engine: object count differs from refs")
	}
	s := Suffix{refs: slices.Clone(refs), objs: slices.Clone(objs), commits: make([]uint32, len(refs))}
	for i, ref := range s.refs {
		commit, err := checkObject(s.objs[i], ref)
		if err != nil {
			return Suffix{}, err
		}
		s.commits[i], s.peak = commit, max(s.peak, commit)
	}
	return s, nil
}

// CatchUp applies the delta suffix refs/objs directly onto d's already-verified
// resident file, updating its rolling checksum incrementally without scanning
// unchanged pages. ErrPinned leaves d intact. After any failed replay d is unusable.
func (d *DB) CatchUp(ctx context.Context, maxPages uint32, h *head.Head, refs []head.Ref, objs []io.ReaderAt) ([]uint32, error) {
	if len(refs) == 0 || len(refs) != len(objs) || h.PageCount > maxPages {
		return nil, errors.New("engine: invalid catch-up objects or page limit")
	}
	f, err := d.retire()
	if err != nil {
		return nil, err
	}
	reopened, pages, err := d.finishCatchUp(ctx, f, maxPages, h, Suffix{refs: refs, objs: objs}, nil)
	if err != nil {
		return nil, err
	}
	d.db, d.conn, d.main, d.pub = reopened.db, reopened.conn, reopened.main, reopened.pub
	return pages, nil
}

// ErrPinned leaves the old image intact for a reader holding a shared flock.
var ErrPinned = errors.New("engine: cannot lock image for replay")

// Protect raw overlays of existing files. Unlinking a hint does not revoke
// a descriptor already held by a reader. Windows byte locks are mandatory
// and do not implement this Unix advisory protocol.
func openTarget(path string, flag int, overlay bool) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_RDWR|flag|NoFollow, 0o600)
	if err == nil && overlay && runtime.GOOS != "windows" {
		if lockErr := Lock(f); lockErr != nil {
			return nil, errors.Join(ErrPinned, lockErr, f.Close())
		}
	}
	return f, err
}

// Acquire exclusive use before giving up SQLite or modifying a single page.
func (d *DB) retire() (*os.File, error) {
	f, err := openTarget(d.path, 0, true)
	if errors.Is(err, ErrPinned) {
		return nil, err
	}
	if err = errors.Join(err, d.close()); err != nil {
		if f != nil {
			f.Close()
		}
		return nil, errors.Join(err, removeFiles(d.path))
	}
	return f, nil
}

// Mirror is a second open copy of a verified resident image. It has no
// SQLite connections and can only be used as staging for that image.
type Mirror struct {
	file  *os.File
	Image Image
	Info  os.FileInfo
}

func (s *Mirror) Discard() error {
	s.file.Close()
	return removeFiles(s.file.Name())
}

// The handle stays open throughout, under the same host trust boundary as
// the resident DB. Reject detected replacement, mutation or journal files.
func (s *Mirror) Intact() bool {
	f, err := s.file.Stat()
	if err != nil || f.Size() != s.Info.Size() || !f.ModTime().Equal(s.Info.ModTime()) || !reflect.DeepEqual(f.Sys(), s.Info.Sys()) {
		return false
	}
	path := s.file.Name()
	st, err := os.Lstat(path)
	if err != nil || !st.Mode().IsRegular() || !os.SameFile(f, st) {
		return false
	}
	for _, suffix := range []string{"-wal", "-shm", ".warm.json"} {
		if _, err := os.Lstat(path + suffix); !os.IsNotExist(err) {
			return false
		}
	}
	return true
}

// Mirror replays an already checked suffix on a retired resident.
// The open file must be discarded or consumed by CatchUpCopy.
func (d *DB) Mirror(ctx context.Context, h *head.Head, s Suffix) (*Mirror, error) {
	if len(s.commits) == 0 {
		return nil, errors.New("engine: expected verified deltas")
	}
	f, err := d.retire()
	if err != nil {
		return nil, err
	}
	m := &Mirror{file: f}
	if m.Image, _, err = d.applySuffix(ctx, f, h, s); err == nil {
		if m.Info, err = f.Stat(); err == nil && m.Info.Size() != int64(m.Image.PageCount)*pageSize {
			err = ErrCorrupt
		}
	}
	if err != nil {
		m.Discard()
		return nil, err
	}
	return m, nil
}

// CatchUpCopy stages from an open mirror of d or copies its settled file
// to stagePath. Both leave d intact for concurrent ReadConcurrent calls.
// On failure the stage is discarded.
func (d *DB) CatchUpCopy(ctx context.Context, stagePath string, mirror *Mirror, maxPages uint32, h *head.Head, s Suffix) (*DB, []uint32, error) {
	if len(s.commits) == 0 || h.PageCount > maxPages {
		err := errors.New("engine: invalid catch-up objects or page limit")
		if mirror != nil {
			err = errors.Join(err, mirror.Discard())
		}
		return nil, nil, err
	}
	if mirror != nil {
		if mirror.Image == d.pub && mirror.Intact() {
			db, pages, err := d.finishCatchUp(ctx, mirror.file, maxPages, h, s, nil)
			if _, held := errors.AsType[*Residue](err); err == nil || held || ctx.Err() != nil {
				return db, pages, err
			}
			// A damaged mirror is expendable. Try the verified resident
			// under the same reservation before falling back to recovery.
		} else if err := mirror.Discard(); err != nil {
			return nil, nil, err
		}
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
	return d.finishCatchUp(ctx, dst, maxPages, h, s, err)
}

func (d *DB) applySuffix(ctx context.Context, dst *os.File, h *head.Head, s Suffix) (Image, []uint32, error) {
	img := d.pub
	pages := make([]uint32, len(s.refs))
	for i, ref := range s.refs {
		var err error
		if s.commits == nil {
			// In-place replay still verifies the entire object before writing.
			img, pages[i], err = apply(ctx, dst, img, ref, s.objs[i], i == 0)
		} else {
			sg := spoolGuard(s.objs[i], ref.Bytes)
			img, pages[i], err = applyGuarded(ctx, dst, img, ref, sg, i == 0, func(p uint32) error {
				if p != s.commits[i] {
					return fmt.Errorf("%w: spool commit changed", ErrCorrupt)
				}
				return nil
			})
			if err != nil && sg.srcErr != nil {
				err = fmt.Errorf("%w: %v", ErrCorrupt, err)
			}
		}
		if err != nil {
			return Image{}, nil, err
		}
	}
	if img != (Image{h.Sequence, h.PageCount, h.DatabaseChecksum}) {
		return Image{}, nil, fmt.Errorf("%w: caught-up image %+v differs from the head", ErrCorrupt, img)
	}
	return img, pages, nil
}

// The in-place and staged paths admit exactly the same images. Finish the
// copy, if any, before changing a page. Always close the file on failure.
func (d *DB) finishCatchUp(ctx context.Context, dst *os.File, maxPages uint32, h *head.Head, s Suffix, err error) (*DB, []uint32, error) {
	stagePath := dst.Name()
	var img Image
	var pages []uint32
	if err == nil {
		img, pages, err = d.applySuffix(ctx, dst, h, s)
	}
	if err = errors.Join(err, dst.Close()); err != nil {
		return nil, nil, errors.Join(err, removeFiles(stagePath))
	}
	reopened, err := open(ctx, d.drv, stagePath, maxPages)
	if err != nil {
		return nil, nil, errors.Join(err, removeFiles(stagePath))
	}
	m, err := reopened.Meta()
	if err == nil && (m.Namespace != h.Namespace || m.Key != h.Key || m.Incarnation != h.Incarnation ||
		m.Schema != h.Schema || m.Sequence != h.Sequence) {
		err = fmt.Errorf("%w: _state_meta does not match the head after catch-up", ErrCorrupt)
	}
	if err != nil {
		return nil, nil, errors.Join(err, reopened.Discard())
	}
	reopened.pub = img
	return reopened, pages, nil
}

const copyChunk = dropWindowBytes / 2

// copyFileCtx copies src into dst in 32 MiB chunks (allowing kernel
// copy_file_range while honoring ctx cancellation between chunks).
func copyFileCtx(ctx context.Context, dst, src *os.File) error {
	release := copyHints(src)
	for copied := int64(0); ; copied += copyChunk {
		if err := ctx.Err(); err != nil {
			return err
		}
		// Do not wrap either file. Let the kernel perform the copy.
		if copied > 0 && release != nil {
			release(copied)
		}
		// Trim the staged copy. Leave the first and most recent
		// chunks cached for the schema, metadata and pending delta.
		if copied >= 4*copyChunk {
			dropCopyWindow(dst, copied-3*copyChunk)
		}
		_, err := io.CopyN(dst, src, copyChunk)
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
	commit, err := checkObject(r, ref)
	if err != nil {
		return img, 0, err
	}
	dec, err := decodeHeader(objectReader(r, int64(ref.Bytes)), ref)
	if err == nil && dec.Header().Commit != commit {
		err = fmt.Errorf("%w: spool commit changed", ErrCorrupt)
	}
	if err != nil {
		return img, 0, err
	}
	return applyDecoder(ctx, f, img, ref, dec, overlay)
}

func applyStream(ctx context.Context, f *os.File, img Image, ref head.Ref, r io.Reader, grow func(uint32) error) (Image, uint32, error) {
	return applyGuarded(ctx, f, img, ref, newStreamGuard(r, ref.Bytes), false, grow)
}

func applyGuarded(ctx context.Context, f *os.File, img Image, ref head.Ref, sg *streamGuard, overlay bool, grow func(uint32) error) (Image, uint32, error) {
	dec, err := decodeHeader(sg, ref)
	if err != nil {
		return img, 0, sg.classify(err)
	}
	// Request space for growth before writing even the first frame.
	// An intermediate link can be larger than the published head.
	if grow != nil {
		if err := grow(dec.Header().Commit); err != nil {
			return img, 0, err
		}
	}
	next, carried, err := applyDecoder(ctx, f, img, ref, dec, overlay)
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
	hasher := ltx.NewHasher()
	var ph ltx.PageHeader
	// Snapshots are contiguous except for SQLite's lock page. Decode up to
	// 32 pages directly into one write, flushing before that hole. Deltas
	// still replace individual pages after checking their old contents.
	const batchPages = 32
	batch := 1
	if snapshot && hd.Commit >= batchPages {
		batch = batchPages
	}
	block, old := make([]byte, batch*pageSize), make([]byte, pageSize)
	used := 0
	prev, grown, carried := uint32(0), uint32(0), uint32(0)
	dropCache := snapshot && int64(hd.Commit)*pageSize > dropWindowBytes
	var dropper writeDropper
	if dropCache {
		dropper = newWriteDropper(f)
	}
	for {
		data := block[used : used+pageSize]
		err := dec.DecodePage(&ph, data)
		if err == io.EOF {
			break
		}
		if err != nil { // the caller separates I/O failures from invalid frames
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
		if err != nil {
			return img, 0, err
		}
		prev, carried = ph.Pgno, carried+1
		if ph.Pgno <= count {
			if _, err := f.ReadAt(old, int64(ph.Pgno-1)*pageSize); err != nil {
				return img, 0, err
			}
			// A compacted delta can cover changes already present (D21).
			// Equal pages cancel in the checksum and need no write.
			if bytes.Equal(old, data) {
				continue
			}
			sum ^= ltx.ChecksumPageWithHasher(hasher, ph.Pgno, old)
		} else {
			grown++
		}
		used += pageSize
		if used == len(block) || ph.Pgno == hd.Commit || ph.Pgno+1 == ltx.LockPgno(pageSize) {
			if _, err := f.WriteAt(block[:used], int64(ph.Pgno)*pageSize-int64(used)); err != nil {
				return img, 0, err
			}
			used = 0
		}
		sum ^= ltx.ChecksumPageWithHasher(hasher, ph.Pgno, data)
		if dropCache && used == 0 {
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
	sum, err := xorOldPages(f, sum, nil, hd.Commit, count)
	if err != nil {
		return img, 0, err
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
	br      *bufio.Reader
	h       hash.Hash
	n       int64
	limit   int64
	srcErr  error // first non-EOF error from the underlying stream
	frame   int   // -1 for the LTX header, then zero-based page frames
	left    int   // unread bytes of the validated frame
	trailer bool
}

func newStreamGuard(r io.Reader, limit uint64) *streamGuard {
	sg := &streamGuard{h: sha256.New(), limit: int64(limit), frame: -1}
	sg.br = bufio.NewReaderSize(&guardSrc{r: r, sg: sg}, int(min(limit, 64<<10)))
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
	if sg.left == 0 {
		if sg.trailer {
			return sg.br.Read(p)
		}
		size, err := frameSize(sg.br, sg.frame)
		if err != nil {
			return 0, err
		}
		sg.frame++
		sg.left, sg.trailer = size, size == ltx.PageHeaderSize
	}
	n, err := sg.br.Read(p[:min(len(p), sg.left)])
	sg.left -= n
	return n, err
}

// frameSize validates the next frame before the decoder sees any of it.
// Peek borrows the existing read buffer without allocating per page.
func frameSize(br *bufio.Reader, frame int) (int, error) {
	if frame < 0 {
		b, err := br.Peek(ltx.HeaderSize)
		if err != nil {
			return 0, err
		}
		var hd ltx.Header
		return ltx.HeaderSize, hd.UnmarshalBinary(b)
	}
	hdr, err := br.Peek(ltx.PageHeaderSize)
	if err != nil {
		return 0, err
	}
	var zero [ltx.PageHeaderSize]byte
	if bytes.Equal(hdr, zero[:]) {
		return ltx.PageHeaderSize, nil
	}
	if frame >= head.MaxPages || binary.BigEndian.Uint16(hdr[4:]) != ltx.PageHeaderFlagSize {
		return 0, fmt.Errorf("unexpected page frame %d", frame)
	}
	const prefix = ltx.PageHeaderSize + 4
	b, err := br.Peek(prefix)
	if err != nil {
		return 0, err
	}
	size := binary.BigEndian.Uint32(b[ltx.PageHeaderSize:])
	if size == 0 || size > maxFrame {
		return 0, fmt.Errorf("page frame of %d bytes", size)
	}
	return prefix + int(size), nil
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

// Read ahead on disk spools so LTX header, size and payload reads do not
// each issue a syscall. Keep the section bound and bypass in-memory tails.
func objectReader(r io.ReaderAt, n int64) io.Reader {
	src := io.NewSectionReader(r, 0, n)
	if _, disk := r.(*os.File); disk {
		return bufio.NewReaderSize(src, 64<<10)
	}
	return src
}

// Allow one byte beyond the reference so an overlong spool cannot pass.
func spoolGuard(r io.ReaderAt, n uint64) *streamGuard {
	return newStreamGuard(io.NewSectionReader(r, 0, int64(n)+1), n)
}

func checkObject(r io.ReaderAt, ref head.Ref) (uint32, error) {
	if ref.Bytes > head.MaxObjectBytes {
		return 0, fmt.Errorf("%w: object of %d bytes", ErrCorrupt, ref.Bytes)
	}
	sg := spoolGuard(r, ref.Bytes)
	// Decode the commit from the same bytes whose digest we check below.
	dec, err := decodeHeader(sg.br, ref)
	if err != nil {
		return 0, err
	}
	for i := 0; ; i++ {
		size, err := frameSize(sg.br, i)
		if err == nil {
			_, err = sg.br.Discard(size)
		}
		if err != nil {
			return 0, fmt.Errorf("%w: %v", ErrCorrupt, err)
		}
		if size == ltx.PageHeaderSize {
			break
		}
	}
	if err := sg.verify(ref); err != nil {
		return 0, fmt.Errorf("%w: %v", ErrCorrupt, err)
	}
	return dec.Header().Commit, nil
}

func decodeHeader(r io.Reader, ref head.Ref) (*ltx.Decoder, error) {
	if ref.Bytes > head.MaxObjectBytes {
		return nil, fmt.Errorf("%w: object of %d bytes", ErrCorrupt, ref.Bytes)
	}
	dec := ltx.NewDecoder(r)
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
		// Check frame bounds and SHA-256 as we count pages.
		sg := spoolGuard(objs[i], ref.Bytes)
		dec, err := decodeHeader(sg, ref)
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
			if err != nil {
				return Object{}, fmt.Errorf("%w: %v", ErrCorrupt, err)
			}
			if err := ctx.Err(); err != nil {
				return Object{}, err
			}
			if ph.Pgno > dec.Header().Commit {
				return Object{}, fmt.Errorf("%w: page %d beyond commit", ErrCorrupt, ph.Pgno)
			}
			if w := int(ph.Pgno / 64); w >= len(used) {
				used = append(used, make([]uint64, w+1-len(used))...)
			}
			used[ph.Pgno/64] |= 1 << (ph.Pgno % 64)
		}
		if err := dec.Close(); err != nil {
			return Object{}, fmt.Errorf("%w: %v", ErrCorrupt, err)
		}
		if err := sg.verify(ref); err != nil {
			return Object{}, fmt.Errorf("%w: %v", ErrCorrupt, err)
		}
		if head.Checksum(dec.Trailer().PostApplyChecksum) != ref.PostChecksum {
			return Object{}, fmt.Errorf("%w: object %d trailer differs from its reference", ErrCorrupt, i)
		}
		commit = dec.Header().Commit
		inputs[i] = ctxReader{ctx, objectReader(objs[i], int64(ref.Bytes))}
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
