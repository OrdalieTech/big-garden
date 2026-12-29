package engine

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/OrdalieTech/big-garden/internal/head"
	"github.com/superfly/ltx"
)

func TestVerifiedStageReads(t *testing.T) {
	f := newFixture(t, 5000)
	f.mutate(t, "CREATE TABLE t(v BLOB)")
	f.publish(t, true)
	live := f.restore(t)
	second := f.restore(t)
	f.mutate(t, "WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM c WHERE i < 5) INSERT INTO t SELECT randomblob(65536) FROM c")
	f.publish(t, false)
	raw := f.objs[1]
	spool, err := os.CreateTemp(f.dir, "delta")
	if err != nil {
		t.Fatal(err)
	}
	defer spool.Close()
	if n, err := spool.Write(raw); err != nil || n != len(raw) {
		t.Fatal(n, err)
	}
	for _, test := range []struct {
		name string
		obj  io.ReaderAt
	}{{"inline", bytes.NewReader(raw)}, {"disk", spool}} {
		r := &compactReader{ReaderAt: test.obj}
		objs := []io.ReaderAt{r}
		var cur *DB
		if test.name == "disk" {
			cur = second
		} else {
			cur = live
		}
		suffix, err := CheckObjects(f.head.Deltas, objs)
		if err != nil || suffix.Peak() != f.head.PageCount {
			t.Fatal(suffix.Peak(), err)
		}
		preflight := r.n
		next, _, err := cur.CatchUpCopy(bg, filepath.Join(t.TempDir(), "stage"), nil, 5000, &f.head, suffix)
		if err != nil {
			t.Fatal(err)
		}
		if next.Published() != f.d.Published() || cur.Published() == next.Published() {
			t.Fatal("wrong image")
		}
		stage := r.n
		m, err := cur.Mirror(bg, &f.head, suffix)
		if err != nil {
			t.Fatal(err)
		}
		if m.Image != next.Published() {
			t.Fatal("wrong mirror")
		}
		if err := m.Discard(); err != nil {
			t.Fatal(err)
		}
		if err := next.Discard(); err != nil {
			t.Fatal(err)
		}
		if preflight != int64(len(raw)) || stage != 2*int64(len(raw)) || r.n != 3*int64(len(raw)) {
			t.Errorf("unexpected stage passes %d %d %d for %d", preflight, stage, r.n, len(raw))
		}
	}
}

func checkedSuffix(t *testing.T, refs []head.Ref, objs []io.ReaderAt) Suffix {
	t.Helper()
	s, err := CheckObjects(refs, objs)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// A replacement can be valid LTX with exactly the same page contents and
// trailer post-checksum. Only the authenticated reference distinguishes it.
func retimeDelta(t *testing.T, raw []byte) []byte {
	t.Helper()
	d := ltx.NewDecoder(bytes.NewReader(raw))
	if err := d.DecodeHeader(); err != nil {
		t.Fatal(err)
	}
	h := d.Header()
	h.Timestamp++
	var out bytes.Buffer
	enc, err := ltx.NewEncoder(&out)
	if err != nil {
		t.Fatal(err)
	}
	if err = enc.EncodeHeader(h); err != nil {
		t.Fatal(err)
	}
	var ph ltx.PageHeader
	buf := make([]byte, pageSize)
	for {
		err = d.DecodePage(&ph, buf)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if err = enc.EncodePage(ph, buf); err != nil {
			t.Fatal(err)
		}
	}
	if err = d.Close(); err != nil {
		t.Fatal(err)
	}
	enc.SetPostApplyChecksum(d.Trailer().PostApplyChecksum)
	if err = enc.Close(); err != nil {
		t.Fatal(err)
	}
	if out.Len() != len(raw) || bytes.Equal(out.Bytes(), raw) {
		t.Fatal("expected different bytes of the same length")
	}
	return out.Bytes()
}

func TestVerifiedStageRejectsChanges(t *testing.T) {
	f := newFixture(t, 1000)
	f.mutate(t, "CREATE TABLE t(v BLOB)")
	f.publish(t, true)
	live, retired := f.restore(t), f.restore(t)
	before := live.Published()
	f.mutate(t, "INSERT INTO t VALUES(randomblob(150000))")
	f.publish(t, false)
	raw := f.objs[1]
	retimed := retimeDelta(t, raw)
	commit := bytes.Clone(raw)
	var hd ltx.Header
	if err := hd.UnmarshalBinary(commit[:ltx.HeaderSize]); err != nil {
		t.Fatal(err)
	}
	hd.Commit++
	changed, err := hd.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	copy(commit, changed)
	frame := bytes.Clone(raw)
	binary.BigEndian.PutUint32(frame[ltx.HeaderSize+ltx.PageHeaderSize:], maxFrame+1)
	r := bytes.NewReader(raw)
	refs, readers := slices.Clone(f.head.Deltas), []io.ReaderAt{r}
	s := checkedSuffix(t, refs, readers)
	// Caller-owned slices can be reused after CheckObjects.
	refs[0] = head.Ref{}
	readers[0] = nil
	// An expanded commit must fail at the header, before the first page.
	dst, err := os.CreateTemp(f.dir, "empty")
	if err != nil {
		t.Fatal(err)
	}
	defer dst.Close()
	r.Reset(commit)
	if _, _, err := live.applySuffix(bg, dst, &f.head, s); !errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), "spool commit changed") {
		t.Fatalf("write before checking growth: %v", err)
	}
	if st, err := dst.Stat(); err != nil || st.Size() != 0 {
		t.Fatalf("destination changed: %v, %v", st, err)
	}
	path := filepath.Join(f.dir, "stage")
	for _, test := range []struct {
		name   string
		data   []byte
		reason string
	}{
		{"commit", commit, "spool commit changed"},
		{"frame", frame, "page frame"},
		{"short", raw[:len(raw)-1], ""},
		{"digest", retimed, "SHA-256"},
	} {
		r.Reset(test.data)
		got, _, err := live.CatchUpCopy(bg, path, nil, 1000, &f.head, s)
		if got != nil || !errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), test.reason) {
			t.Fatalf("%s: %v", test.name, err)
		}
		if _, err := os.Stat(path); !os.IsNotExist(err) || live.Published() != before {
			t.Fatalf("%s damaged resident or leaked stage: %v", test.name, err)
		}
	}
	if m, err := retired.Mirror(bg, &f.head, s); m != nil || !errors.Is(err, ErrCorrupt) || !strings.Contains(err.Error(), "SHA-256") {
		t.Fatalf("mirror: %v", err)
	}
	r.Reset(raw)
	d, _, err := live.CatchUpCopy(bg, path, nil, 1000, &f.head, s)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Discard()
	if d.Published() != f.d.Published() {
		t.Fatal("did not recover")
	}
}
