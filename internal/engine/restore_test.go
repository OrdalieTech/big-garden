package engine

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"testing/iotest"
	"time"

	"github.com/OrdalieTech/big-garden/internal/head"
	"github.com/superfly/ltx"
)

func TestCatchUpCopyFileSpool(t *testing.T) {
	f := newFixture(t, 1000)
	f.mutate(t, "CREATE TABLE t(v BLOB)")
	f.publish(t, true)
	live := f.restore(t)
	f.mutate(t, "INSERT INTO t VALUES(randomblob(90000))")
	delta := f.publish(t, false)
	spool, err := os.CreateTemp(f.dir, "delta")
	if err != nil {
		t.Fatal(err)
	}
	defer spool.Close()
	if _, err := spool.Write(f.objs[1]); err != nil {
		t.Fatal(err)
	}
	checked := checkedSuffix(t, f.head.Deltas, []io.ReaderAt{spool})
	// Grow the spool after preflight. Both replay and a fresh check must reject it.
	if _, err := spool.Write([]byte{0}); err != nil {
		t.Fatal(err)
	}
	if _, err := CheckObjects(f.head.Deltas, []io.ReaderAt{spool}); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("extra byte: %v", err)
	}
	path := filepath.Join(f.dir, "staged")
	stage := func(ctx context.Context) (*DB, []uint32, error) {
		return live.CatchUpCopy(ctx, path, nil, 1000, &f.head, checked)
	}
	canceled, cancel := context.WithCancel(bg)
	cancel()
	for _, tc := range []struct {
		ctx  context.Context
		want error
	}{{canceled, context.Canceled}, {bg, ErrCorrupt}} {
		if _, _, err := stage(tc.ctx); !errors.Is(err, tc.want) {
			t.Fatalf("extra byte on disk: got %v, want %v", err, tc.want)
		}
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("partial stage retained: %v", err)
		}
	}
	if err := spool.Truncate(int64(delta.Ref.Bytes)); err != nil {
		t.Fatal(err)
	}
	next, pages, err := stage(bg)
	if err != nil {
		t.Fatal(err)
	}
	defer next.Discard()
	if len(pages) != 1 || pages[0] != delta.Pages || next.Published() != f.d.Published() {
		t.Fatalf("staged pages %v, image %+v", pages, next.Published())
	}
	if scalar(t, live.conn, "SELECT count(*) FROM t") != "0" || scalar(t, next.conn, "SELECT length(v) FROM t") != "90000" {
		t.Fatal("unexpected live or staged image")
	}
	// A local spool error cannot trigger a destructive in-place retry.
	if err := spool.Close(); err != nil {
		t.Fatal(err)
	}
	path = filepath.Join(f.dir, "closed")
	if _, _, err := stage(bg); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("closed spool: %v", err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("stage retained on read failure: %v", err)
	}
}

func TestRestoreStreamBatches(t *testing.T) {
	f := newFixture(t, 1000)
	f.mutate(t, "CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB)")
	f.mutate(t, "INSERT INTO t(v) SELECT randomblob(3000) FROM (WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM c WHERE i < 75) SELECT i FROM c)")
	snapshot := f.publish(t, true)
	f.mutate(t, "UPDATE t SET v = randomblob(2700) WHERE id IN (1, 37, 75)")
	delta := f.publish(t, false)
	path := filepath.Join(f.dir, "restored")
	open := func(ref head.Ref) (io.ReadCloser, error) {
		b := f.objs[0]
		if ref == delta.Ref {
			b = f.objs[1]
		}
		return io.NopCloser(iotest.OneByteReader(bytes.NewReader(b))), nil
	}
	d, pages, err := RestoreStream(bg, plain, path, 1000, &f.head, nil, open)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Discard()
	if len(pages) != 2 || pages[0] != snapshot.Pages || pages[1] != delta.Pages {
		t.Fatalf("page counts %v", pages)
	}
	want, err := os.ReadFile(f.d.path)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("restored bytes differ from published image: %v", err)
	}
}

func TestRestoreStreamRejects(t *testing.T) {
	f := newFixture(t, 1000)
	f.mutate(t, "CREATE TABLE t(id INTEGER PRIMARY KEY)")
	f.publish(t, true)
	b := f.objs[0]
	frame, header, empty := bytes.Clone(b), bytes.Clone(b), bytes.Clone(b)
	binary.BigEndian.PutUint32(frame[ltx.HeaderSize+ltx.PageHeaderSize:], maxFrame+1)
	header[0] ^= 1
	clear(empty[12:16]) // LTX commit page count
	dropped := errors.New("connection dropped")
	for _, tc := range []struct {
		name  string
		input io.Reader
		want  error
	}{
		{"oversized frame", bytes.NewReader(frame), ErrCorrupt},
		{"bad header", bytes.NewReader(header), ErrCorrupt},
		{"zero pages", bytes.NewReader(empty), ErrCorrupt},
		{"short prefix", bytes.NewReader(b[:ltx.HeaderSize+ltx.PageHeaderSize+2]), ErrCorrupt},
		{"short trailer", bytes.NewReader(b[:len(b)-1]), ErrCorrupt},
		{"extra bytes", io.MultiReader(bytes.NewReader(b), bytes.NewReader([]byte{1})), ErrCorrupt},
		{"header read error", io.MultiReader(bytes.NewReader(b[:4]), iotest.ErrReader(dropped)), dropped},
		{"frame read error", io.MultiReader(bytes.NewReader(b[:ltx.HeaderSize+2]), iotest.ErrReader(dropped)), dropped},
	} {
		path := filepath.Join(f.dir, "restored")
		_, _, err := RestoreStream(bg, plain, path, 1000, &f.head, nil, func(head.Ref) (io.ReadCloser, error) {
			return io.NopCloser(tc.input), nil
		})
		if !errors.Is(err, tc.want) {
			t.Errorf("%s: expected %v, got %v", tc.name, tc.want, err)
		}
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("%s: partial image retained: %v", tc.name, err)
		}
	}
}

// TestRestoreRejects tampers with every input Restore and Compact trust and
// requires an ErrCorrupt failure that leaves no file behind.
func TestRestoreRejects(t *testing.T) {
	f := newFixture(t, 1000)
	f.mutate(t, "CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB)")
	f.mutate(t, "INSERT INTO t(v) SELECT randomblob(900) FROM (WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM c WHERE i < 50) SELECT i FROM c)")
	f.publish(t, true)
	f.mutate(t, "UPDATE t SET v = zeroblob(5) WHERE id % 4 = 0")
	f.publish(t, false)
	f.mutate(t, "DELETE FROM t WHERE id > 20") // shrinks (auto_vacuum)
	f.publish(t, false)
	f.restore(t)

	type tamper func(h *head.Head, objs [][]byte)
	resha := func(h *head.Head, objs [][]byte, i int) { // keep length/SHA consistent with tampered bytes
		ref := &h.Snapshot
		if i > 0 {
			ref = &h.Deltas[i-1]
		}
		ref.SHA256, ref.Bytes = sha256.Sum256(objs[i]), uint64(len(objs[i]))
	}
	cases := map[string]tamper{
		"snapshot byte":       func(h *head.Head, o [][]byte) { o[0][200] ^= 1 },
		"delta byte":          func(h *head.Head, o [][]byte) { o[1][150] ^= 1 },
		"delta byte, resha":   func(h *head.Head, o [][]byte) { o[1][150] ^= 1; resha(h, o, 1) },
		"trailer post, resha": func(h *head.Head, o [][]byte) { o[2][len(o[2])-10] ^= 1; resha(h, o, 2) },
		"truncated, resha":    func(h *head.Head, o [][]byte) { o[2] = o[2][:len(o[2])-1]; resha(h, o, 2) },
		"trailing, resha":     func(h *head.Head, o [][]byte) { o[2] = append(o[2], 0); resha(h, o, 2) },
		"frame size, resha":   func(h *head.Head, o [][]byte) { o[1][100+6] = 0xff; resha(h, o, 1) },
		"length":              func(h *head.Head, o [][]byte) { h.Deltas[0].Bytes++ },
		"missing delta":       func(h *head.Head, o [][]byte) { h.Deltas = h.Deltas[1:]; copy(o[1:], o[2:]) },
		"swapped deltas": func(h *head.Head, o [][]byte) {
			h.Deltas[0], h.Deltas[1] = h.Deltas[1], h.Deltas[0]
			o[1], o[2] = o[2], o[1]
		},
		"head checksum":     func(h *head.Head, o [][]byte) { h.DatabaseChecksum ^= 1 },
		"ref post checksum": func(h *head.Head, o [][]byte) { h.Deltas[1].PostChecksum ^= 1 },
		"ref pre checksum":  func(h *head.Head, o [][]byte) { h.Deltas[0].PreChecksum ^= 1 },
		"ref range":         func(h *head.Head, o [][]byte) { h.Deltas[1].MaxSequence++ },
		"head page count":   func(h *head.Head, o [][]byte) { h.PageCount++ },
		"head sequence":     func(h *head.Head, o [][]byte) { h.Sequence++ },
		"head schema":       func(h *head.Head, o [][]byte) { h.Schema++ },
		"head key":          func(h *head.Head, o [][]byte) { h.Key = "other" },
		"head incarnation":  func(h *head.Head, o [][]byte) { h.Incarnation[0] ^= 1 },
		"delta as snapshot": func(h *head.Head, o [][]byte) { h.Snapshot, o[0] = h.Deltas[0], o[1] },
	}
	for name, fn := range cases {
		h := f.head
		h.Deltas = append([]head.Ref{}, f.head.Deltas...)
		objs := make([][]byte, len(f.objs))
		for i, b := range f.objs {
			objs[i] = bytes.Clone(b)
		}
		fn(&h, objs)
		path := filepath.Join(t.TempDir(), "db")
		d, _, err := Restore(bg, plain, path, 1000, &h, readers(objs[:len(h.Deltas)+1]), nil)
		if err == nil {
			d.Discard()
			t.Errorf("%s: restored", name)
			continue
		}
		if !errors.Is(err, ErrCorrupt) {
			t.Errorf("%s: %v is not ErrCorrupt", name, err)
		}
		if entries, _ := os.ReadDir(filepath.Dir(path)); len(entries) != 0 {
			t.Errorf("%s: left %d files", name, len(entries))
		}
	}

	// Compact verifies the chain itself: the ltx compactor does not check
	// that a pre-checksum equals the previous post-checksum.
	refs := append([]head.Ref{f.head.Snapshot}, f.head.Deltas...)
	for name, mod := range map[string]func([]head.Ref){
		"broken checksum chain": func(r []head.Ref) { r[2].PreChecksum = r[0].PostChecksum },
		"gap":                   func(r []head.Ref) { r[2].MinSequence++ },
		"wrong sha":             func(r []head.Ref) { r[1].SHA256[0] ^= 1 },
		"wrong length":          func(r []head.Ref) { r[2].Bytes++ },
		"wrong trailer":         func(r []head.Ref) { r[2].PostChecksum ^= 1 },
	} {
		r := append([]head.Ref{}, refs...)
		mod(r)
		if _, err := Compact(bg, io.Discard, r, readers(f.objs)); !errors.Is(err, ErrCorrupt) {
			t.Errorf("compact with %s: %v", name, err)
		}
	}
	var b bytes.Buffer
	c, err := Compact(bg, &b, refs[1:], readers(f.objs[1:]))
	if err != nil || c.Ref.MinSequence != refs[1].MinSequence || c.Ref.PostChecksum != refs[2].PostChecksum {
		t.Fatalf("compact deltas: %+v %v", c, err)
	}
	h := f.head
	h.Deltas = []head.Ref{c.Ref}
	d, _, err := Restore(bg, plain, filepath.Join(t.TempDir(), "db"), 1000, &h, readers([][]byte{f.objs[0], b.Bytes()}), nil)
	if err != nil {
		t.Fatalf("restore from compacted delta: %v", err)
	}
	d.Discard()
}

// TestRestoreOpensWithoutWriting: opening a restored image commits nothing,
// so its WAL stays empty and a Snapshot reproduces the head's checksum (an
// Export after activation, M9).
func TestRestoreOpensWithoutWriting(t *testing.T) {
	f := newFixture(t, 1000)
	f.mutate(t, "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
	f.publish(t, true)
	f.mutate(t, "INSERT INTO t(v) VALUES ('a')")
	f.publish(t, false)
	d := f.restore(t)
	if st, err := os.Stat(d.path + "-wal"); err != nil || st.Size() != 0 {
		t.Fatalf("WAL after restore: %v %v", st.Size(), err)
	}
	o, err := d.Snapshot(io.Discard)
	if err != nil || o.Ref.PostChecksum != f.head.DatabaseChecksum || o.Ref.MaxSequence != f.head.Sequence || o.PageCount != f.head.PageCount {
		t.Fatalf("snapshot after restore %+v %v, head %+v", o, err, f.head)
	}
}

func TestCatchUpCopyRecoversBadMirror(t *testing.T) {
	f := newFixture(t, 1000)
	f.mutate(t, "CREATE TABLE t(v INTEGER)")
	f.publish(t, true)
	retired := f.restore(t)
	f.mutate(t, "INSERT INTO t VALUES (1)")
	f.publish(t, false)
	live := f.restore(t)
	m, err := retired.Mirror(bg, &f.head, checkedSuffix(t, f.head.Deltas, readers(f.objs[1:])))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Discard()
	// Simulate damage that evaded the cheap identity checks. Replay still
	// has to verify replaced pages and retry against the untouched live DB.
	if _, err := m.file.WriteAt([]byte("X"), 0); err != nil {
		t.Fatal(err)
	}
	m.Info, err = m.file.Stat()
	if err != nil || !m.Intact() {
		t.Fatalf("test mirror unavailable: %v", err)
	}
	f.mutate(t, "UPDATE t SET v=2")
	f.publish(t, false)
	stage := filepath.Join(f.dir, "stage")
	next, _, err := live.CatchUpCopy(bg, stage, m, 1000, &f.head, checkedSuffix(t, f.head.Deltas[1:], readers(f.objs[2:])))
	if err != nil {
		t.Fatal(err)
	}
	defer next.Discard()
	if next.Path() != stage || next.Published().Checksum != f.head.DatabaseChecksum {
		t.Fatal("did not recover from the intact resident")
	}
	if _, err := os.Stat(m.file.Name()); !os.IsNotExist(err) {
		t.Fatalf("bad copy remained: %v", err)
	}
}

type compactReader struct {
	io.ReaderAt
	n      int64
	calls  int
	cancel context.CancelFunc
}

func (r *compactReader) ReadAt(p []byte, off int64) (int, error) {
	n, err := r.ReaderAt.ReadAt(p, off)
	r.calls++
	r.n += int64(n)
	if r.cancel != nil {
		r.cancel()
	}
	return n, err
}

// An inline tail followed by a file-sized delta.
func compactSpool(t testing.TB) (*fixture, *os.File) {
	t.Helper()
	f := newFixture(t, 1000)
	f.mutate(t, "CREATE TABLE t(v BLOB)")
	f.publish(t, true)
	f.mutate(t, "INSERT INTO t VALUES (1)")
	f.publish(t, false)
	f.mutate(t, "WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM c WHERE i < 32) INSERT INTO t SELECT randomblob(65536) FROM c")
	f.publish(t, false)
	spool, err := os.CreateTemp(f.dir, "delta")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { spool.Close() })
	if _, err := spool.Write(f.objs[2]); err != nil {
		t.Fatal(err)
	}
	return f, spool
}

func TestCompactPasses(t *testing.T) {
	f, spool := compactSpool(t)
	tail, delta := &compactReader{ReaderAt: bytes.NewReader(f.objs[1])}, &compactReader{ReaderAt: spool}
	var out bytes.Buffer
	got, err := Compact(bg, &out, f.head.Deltas, []io.ReaderAt{tail, delta})
	if err != nil {
		t.Fatal(err)
	}
	for i, r := range []*compactReader{tail, delta} {
		size := int64(f.head.Deltas[i].Bytes)
		t.Logf("input %d: %d bytes read from %d", i, r.n, size)
		if r.n > 2*size {
			t.Errorf("input %d read more than twice", i)
		}
	}
	f.head.Deltas = []head.Ref{got.Ref}
	f.objs = [][]byte{f.objs[0], out.Bytes()}
	f.restore(t)
}

func TestCompactCancelPreflight(t *testing.T) {
	f, spool := compactSpool(t)
	ctx, cancel := context.WithCancel(bg)
	defer cancel()
	r := &compactReader{ReaderAt: spool, cancel: cancel}
	var out bytes.Buffer
	_, err := Compact(ctx, &out, f.head.Deltas, []io.ReaderAt{bytes.NewReader(f.objs[1]), r})
	t.Logf("canceled after %d bytes read from %d", r.n, len(f.objs[2]))
	if !errors.Is(err, context.Canceled) || out.Len() != 0 || r.n > 64<<10 {
		t.Fatalf("cancel: %v, %d bytes read, %d written", err, r.n, out.Len())
	}
}

func TestCompactRejectsInput(t *testing.T) {
	f, spool := compactSpool(t)
	if err := spool.Close(); err != nil {
		t.Fatal(err)
	}
	delta := f.objs[2]
	frame := bytes.Clone(delta)
	binary.BigEndian.PutUint32(frame[ltx.HeaderSize+ltx.PageHeaderSize:], maxFrame+1)
	for _, tc := range []struct {
		name string
		r    io.ReaderAt
	}{
		{"closed spool", spool},
		{"missing trailer", bytes.NewReader(delta[:len(delta)-ltx.TrailerSize])},
		{"extra byte", bytes.NewReader(append(bytes.Clone(delta), 0))},
		{"oversized frame", bytes.NewReader(frame)},
	} {
		var out bytes.Buffer
		_, err := Compact(bg, &out, f.head.Deltas, []io.ReaderAt{bytes.NewReader(f.objs[1]), tc.r})
		if !errors.Is(err, ErrCorrupt) || out.Len() != 0 {
			t.Errorf("%s: %v, %d bytes written", tc.name, err, out.Len())
		}
	}
}

func BenchmarkCompactSpool(b *testing.B) {
	f, spool := compactSpool(b)
	inputs := []io.ReaderAt{bytes.NewReader(f.objs[1]), spool}
	b.SetBytes(int64(len(f.objs[1]) + len(f.objs[2])))
	for b.Loop() {
		if _, err := Compact(bg, io.Discard, f.head.Deltas, inputs); err != nil {
			b.Fatal(err)
		}
	}
}

// An append-mode handle rejects WriteAt. Replaying a page that is already
// present must still count it and validate the resulting image.
func TestReplayIdenticalPage(t *testing.T) {
	f, err := os.OpenFile(filepath.Join(t.TempDir(), "image"), os.O_CREATE|os.O_TRUNC|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	data := bytes.Repeat([]byte{0x5f}, pageSize)
	if _, err := f.Write(data); err != nil {
		t.Fatal(err)
	}
	base := Image{1, 1, head.Checksum(ltx.ChecksumPage(1, data))}
	var buf bytes.Buffer
	enc, err := newEncoder(&buf, 1, 2, 2, base.Checksum)
	if err != nil {
		t.Fatal(err)
	}
	enc.sum = 0 // page 1 replaces the only page
	if err := enc.page(1, data); err != nil {
		t.Fatal(err)
	}
	o, err := enc.close()
	if err != nil {
		t.Fatal(err)
	}
	got, pages, err := apply(bg, f, base, o.Ref, bytes.NewReader(buf.Bytes()), false)
	if err != nil || got != (Image{2, 1, base.Checksum}) || pages != 1 {
		t.Fatalf("replayed %+v with %d frames: %v", got, pages, err)
	}
	o.Ref.PostChecksum ^= 1
	if _, _, err := apply(bg, f, base, o.Ref, bytes.NewReader(buf.Bytes()), false); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("bad checksum accepted: %v", err)
	}
}

// A follower can be inside the compacted sequence range. Verify the whole
// file including unchanged pages and the original frame count.
func TestReplayCompactedOverlap(t *testing.T) {
	f, _ := compactSpool(t)
	live := f.restore(t)
	old := f.restore(t)
	f.mutate(t, "UPDATE t SET v=2 WHERE rowid=1")
	f.publish(t, false)
	var buf bytes.Buffer
	o, err := Compact(bg, &buf, f.head.Deltas, readers(f.objs[1:]))
	if err != nil {
		t.Fatal(err)
	}
	checked := checkedSuffix(t, []head.Ref{o.Ref}, []io.ReaderAt{bytes.NewReader(buf.Bytes())})
	staged, counts, err := live.CatchUpCopy(bg, filepath.Join(f.dir, "overlap"), nil, 1000, &f.head, checked)
	if err != nil {
		t.Fatal(err)
	}
	defer staged.Discard()
	if len(counts) != 1 || counts[0] != o.Pages || staged.Published() != f.d.Published() {
		t.Fatalf("staged overlap: %+v %v", staged.Published(), counts)
	}
	mirror, err := old.Mirror(bg, &f.head, checked)
	if err != nil {
		t.Fatal(err)
	}
	defer mirror.Discard()
	if mirror.Image != staged.Published() {
		t.Fatalf("mirrored overlap: %+v", mirror.Image)
	}
	pages, err := live.CatchUp(bg, 1000, &f.head, []head.Ref{o.Ref}, []io.ReaderAt{bytes.NewReader(buf.Bytes())})
	if err != nil || len(pages) != 1 || pages[0] != o.Pages || live.Published() != f.d.Published() {
		t.Fatalf("caught up %+v with %v frames, want %+v with %d: %v", live.Published(), pages, f.d.Published(), o.Pages, err)
	}
	want, err := os.ReadFile(f.d.path)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(live.path); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("replayed file differs from published image: %v", err)
	}
}

// The off-lock encoder must emit the same bytes as the SQLite reader,
// including a short final block. A short copy still fails.
func TestSnapshotFileBlocks(t *testing.T) {
	f, _ := compactSpool(t)
	image := f.d.Published()
	var fromDB, fromFile bytes.Buffer
	imageData, err := os.ReadFile(f.d.path)
	if err != nil {
		t.Fatal(err)
	}
	want, err := f.d.Snapshot(&fromDB)
	if err != nil {
		t.Fatal(err)
	}
	src := &compactReader{ReaderAt: bytes.NewReader(imageData)}
	got, err := SnapshotFile(&fromFile, src, image)
	if err != nil || got != want || !bytes.Equal(fromDB.Bytes(), fromFile.Bytes()) {
		t.Fatalf("file snapshot mismatch %v", err)
	}
	t.Logf("%d pages in %d reads", image.PageCount, src.calls)
	if src.n != int64(len(imageData)) || src.calls > (len(imageData)+(64<<10)-1)/(64<<10) {
		t.Errorf("read %d bytes in %d calls for %d", src.n, src.calls, len(imageData))
	}
	if _, err := SnapshotFile(io.Discard, bytes.NewReader(imageData[:len(imageData)-1]), image); err == nil {
		t.Error("short copy accepted")
	}
	bad := imageData
	bad[len(bad)-1] ^= 1
	if _, err := SnapshotFile(io.Discard, bytes.NewReader(bad), image); !errors.Is(err, ErrCorrupt) {
		t.Errorf("damaged copy: %v", err)
	}
}

// A canceled context cannot mask a bad checksum or make an interrupted
// overlay reusable. Only an untouched image matching the head survives.
func TestWarmInterruptedBeforeOpen(t *testing.T) {
	f := newFixture(t, 1000)
	f.mutate(t, "CREATE TABLE t(v)")
	f.publish(t, true)
	from, h := f.d.Published(), f.head
	data, err := os.ReadFile(f.d.path)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithDeadline(bg, time.Time{})
	defer cancel()
	path := filepath.Join(f.dir, "claim")
	check := func(target *head.Head, objs []io.ReaderAt, want error, keep bool) {
		t.Helper()
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
		d, _, err := Restore(ctx, plain, path, 1000, target, objs, &from)
		if d != nil || !errors.Is(err, want) || errors.Is(err, ErrWarmInterrupted) != keep {
			t.Fatalf("restore: db=%v err=%v, want %v, keep=%t", d, err, want, keep)
		}
		if _, err := os.Stat(path); (keep && err != nil) || (!keep && !os.IsNotExist(err)) {
			t.Fatalf("claim after failure: %v, keep=%t", err, keep)
		}
	}
	check(&h, nil, context.DeadlineExceeded, true)
	data[len(data)-1] ^= 1
	check(&h, nil, ErrCorrupt, false)
	data[len(data)-1] ^= 1
	f.mutate(t, "INSERT INTO t VALUES (1)")
	f.publish(t, false)
	check(&f.head, readers(f.objs[1:]), context.DeadlineExceeded, false)
}
