package engine

import (
	"bytes"
	"context"
	crand "crypto/rand"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/OrdalieTech/big-garden/internal/head"
	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

var bg = context.Background()

// plain is a Driver without extensions.
var plain = func() *Driver {
	d, err := NewDriver(nil)
	if err != nil {
		panic(err)
	}
	return d
}()

func opID(n uint64) head.OpID {
	var id head.OpID
	binary.BigEndian.PutUint64(id[:], n)
	binary.BigEndian.PutUint64(id[8:], n*0x9e3779b97f4a7c15)
	return id
}

func commit(n uint64) Commit {
	c := Commit{ID: opID(n), Schema: 1}
	c.Bound[0] = byte(n)
	return c
}

// fixture is a created database plus its published objects, so tests can
// restore it.
type fixture struct {
	t    *testing.T
	d    *DB
	dir  string
	n    uint64 // operation IDs used
	head head.Head
	objs [][]byte
}

func newFixture(t testing.TB, maxPages uint32) *fixture {
	t.Helper()
	dir := t.TempDir()
	f := &fixture{dir: dir}
	if tt, ok := t.(*testing.T); ok {
		f.t = tt
	}
	ns, inc := head.NewID(), head.NewID()
	d, err := Create(bg, plain, filepath.Join(dir, "db"), maxPages, ns, "key", inc)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Discard() })
	f.d = d
	f.head = head.Head{Namespace: ns, Key: "key", Incarnation: inc, Schema: 1}
	return f
}

// mutate runs one mutation and fails the test on error.
func (f *fixture) mutate(t testing.TB, sql string, args ...any) uint64 {
	t.Helper()
	f.n++
	_, seq, err := f.d.Mutate(commit(f.n), func(tx *Tx) ([]byte, error) {
		_, err := tx.Exec(bg, sql, args...)
		return nil, err
	})
	if err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	return seq
}

// publish captures the pending mutations as a delta (or the first one as a
// snapshot), checkpoints, and records it in the fixture's head.
func (f *fixture) publish(t testing.TB, snapshot bool) Object {
	t.Helper()
	var b bytes.Buffer
	var o Object
	var err error
	if snapshot || len(f.objs) == 0 {
		o, err = f.d.Snapshot(&b)
		f.objs, f.head.Deltas = nil, []head.Ref{}
	} else {
		o, err = f.d.Delta(&b)
	}
	if err != nil {
		t.Fatal(err)
	}
	if err := f.d.Checkpoint(Image{o.Ref.MaxSequence, o.PageCount, o.Ref.PostChecksum}); err != nil {
		t.Fatal(err)
	}
	if len(f.objs) == 0 {
		f.head.Snapshot = o.Ref
	} else {
		f.head.Deltas = append(f.head.Deltas, o.Ref)
	}
	f.objs = append(f.objs, b.Bytes())
	f.head.Sequence, f.head.PageCount, f.head.DatabaseChecksum = o.Ref.MaxSequence, o.PageCount, o.Ref.PostChecksum
	return o
}

func readers(objs [][]byte) []io.ReaderAt {
	r := make([]io.ReaderAt, len(objs))
	for i, b := range objs {
		r[i] = bytes.NewReader(b)
	}
	return r
}

// restore rebuilds the fixture's published head into a new file.
func (f *fixture) restore(t testing.TB) *DB {
	t.Helper()
	d, _, err := Restore(bg, plain, filepath.Join(t.TempDir(), "restored"), head.MaxPages, &f.head, readers(f.objs), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Discard() })
	return d
}

func scalar(t testing.TB, c interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, q string) string {
	t.Helper()
	var v string
	if err := c.QueryRowContext(bg, q).Scan(&v); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return v
}

func TestCreateSettings(t *testing.T) {
	f := newFixture(t, 1000)
	for q, want := range map[string]string{"PRAGMA page_size": "4096", "PRAGMA journal_mode": "wal",
		"PRAGMA wal_autocheckpoint": "0", "PRAGMA synchronous": "0", "PRAGMA trusted_schema": "0",
		"PRAGMA auto_vacuum": "1", "PRAGMA max_page_count": "1000", "PRAGMA foreign_keys": "1"} {
		if got := scalar(t, f.d.conn, q); got != want {
			t.Errorf("%s = %s, want %s", q, got, want)
		}
	}
	if v, _ := sqlite.Limit(f.d.conn, sqlite3.SQLITE_LIMIT_ATTACHED, -1); v != 0 {
		t.Errorf("attached limit %d", v)
	}
	// Defensive mode is on: even library SQL cannot make the schema writable.
	if err := f.d.exec("PRAGMA writable_schema=ON"); err != nil || scalar(t, f.d.conn, "PRAGMA writable_schema") != "0" {
		t.Errorf("defensive mode off: %v", err)
	}
	// URI metacharacters in the path reach the intended file.
	odd := filepath.Join(f.dir, "a?b%c#d e&mode=rwc")
	if err := os.Mkdir(odd, 0o700); err != nil {
		t.Fatal(err)
	}
	od, err := Create(bg, plain, filepath.Join(odd, "db?x"), 1000, head.ID{}, "k", head.ID{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(odd, "db?x")); err != nil {
		t.Fatalf("odd path: %v", err)
	}
	od.Discard()
	if entries, _ := os.ReadDir(odd); len(entries) != 0 {
		t.Fatalf("odd path left %d files", len(entries))
	}
	st, err := os.Stat(f.d.path)
	if err != nil || st.Mode().Perm() != 0o600 {
		t.Fatalf("db file mode: %v %v", st.Mode(), err)
	}
	m, err := f.d.Meta()
	if err != nil || m.Sequence != 0 || m.Key != "key" || m.Incarnation != f.head.Incarnation {
		t.Fatalf("meta %+v %v", m, err)
	}
	// Genesis never reuses a file; an existing path is refused for both
	// creation and restoration, and a missing file is never created by open.
	if _, err := Create(bg, plain, f.d.path, 1000, head.ID{}, "k", head.ID{}); !errors.Is(err, os.ErrExist) {
		t.Fatalf("Create over an existing file: %v", err)
	}
	if _, _, err := Restore(bg, plain, f.d.path, 1000, &f.head, []io.ReaderAt{bytes.NewReader(nil)}, nil); !errors.Is(err, os.ErrExist) {
		t.Fatal("Restore over an existing file")
	}
	missing := filepath.Join(f.dir, "missing")
	if _, err := open(bg, plain, missing, 1000); err == nil {
		t.Fatal("open created a missing file")
	}
	if _, err := os.Stat(missing); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("open left a file: %v", err)
	}
	if _, err := Create(bg, plain, "relative", 1000, head.ID{}, "k", head.ID{}); err == nil {
		os.Remove("relative")
		t.Fatal("relative path accepted")
	}
	// Discard deletes every file (DECISIONS D10).
	f.mutate(t, "CREATE TABLE t(a)")
	if err := f.d.Discard(); err != nil {
		t.Fatal(err)
	}
	for _, s := range []string{"", "-wal", "-shm"} {
		if _, err := os.Stat(f.d.path + s); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("%s survived Discard: %v", s, err)
		}
	}
}

func TestMutateReceiptsAndRollback(t *testing.T) {
	f := newFixture(t, 1000)
	f.mutate(t, "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
	f.publish(t, true)

	// A committed mutation stores its receipt with the result.
	res, seq, err := f.d.Mutate(commit(10), func(tx *Tx) ([]byte, error) {
		_, err := tx.Exec(bg, "INSERT INTO t(v) VALUES ('a')")
		return []byte("ok"), err
	})
	if err != nil || string(res) != "ok" || seq != 2 {
		t.Fatalf("mutate: %q %d %v", res, seq, err)
	}
	r, ok, err := f.d.Receipt(opID(10))
	if err != nil || !ok || string(r.Result) != "ok" || r.Sequence != 2 || r.InputHash != commit(10).Bound {
		t.Fatalf("receipt %+v %v %v", r, ok, err)
	}
	if _, ok, _ := f.d.Receipt(opID(11)); ok {
		t.Fatal("phantom receipt")
	}
	// A callback error is returned unchanged and rolls everything back,
	// including the receipt and the sequence.
	boom := errors.New("boom")
	_, _, err = f.d.Mutate(commit(11), func(tx *Tx) ([]byte, error) {
		tx.Exec(bg, "INSERT INTO t(v) VALUES ('b')")
		return nil, boom
	})
	if err != boom {
		t.Fatalf("callback error changed: %v", err)
	}
	// A panicking callback also rolls back and leaves the connection usable.
	func() {
		defer func() { recover() }()
		f.d.Mutate(commit(12), func(tx *Tx) ([]byte, error) {
			tx.Exec(bg, "INSERT INTO t(v) VALUES ('c')")
			panic("callback panic")
		})
	}()
	// A duplicate operation ID is refused by the receipt key.
	if _, _, err := f.d.Mutate(commit(10), func(*Tx) ([]byte, error) { return nil, nil }); err == nil {
		t.Fatal("duplicate operation ID committed")
	}
	if got := scalar(t, f.d.conn, "SELECT group_concat(v) FROM t"); got != "a" {
		t.Fatalf("rows after rollbacks: %s", got)
	}
	if m, _ := f.d.Meta(); m.Sequence != 2 {
		t.Fatalf("sequence %d after rollbacks", m.Sequence)
	}
	if _, ok, _ := f.d.Receipt(opID(11)); ok {
		t.Fatal("receipt of a failed callback survived")
	}

	// The handle is dead after its callback, also from a leaked goroutine.
	var leaked *Tx
	f.d.Mutate(commit(13), func(tx *Tx) ([]byte, error) { leaked = tx; return nil, nil })
	if _, err := leaked.Exec(bg, "INSERT INTO t(v) VALUES ('late')"); err != ErrScope {
		t.Fatalf("leaked Tx: %v", err)
	}
	if err := leaked.Query(bg, "SELECT 1", nil, nil); err != ErrScope {
		t.Fatalf("leaked Tx query: %v", err)
	}
	var view *View
	got, err := f.d.Read(func(v *View) ([]byte, error) {
		view = v
		var s string
		err := v.Query(bg, "SELECT group_concat(v) FROM t", nil, func(r *sql.Rows) error {
			r.Next()
			return r.Scan(&s)
		})
		return []byte(s), err
	})
	if err != nil || string(got) != "a" {
		t.Fatalf("read: %q %v", got, err)
	}
	if err := view.Query(bg, "SELECT 1", nil, nil); err != ErrScope {
		t.Fatalf("leaked View: %v", err)
	}

	// Receipt floor: receipts at or below the floor are pruned, at most
	// 1000 per mutation, and the stored floor never retreats.
	for i := uint64(100); i < 1300; i++ {
		c := commit(i)
		binary.BigEndian.PutUint64(c.ID[:], i) // timestamp i
		if _, _, err := f.d.Mutate(c, func(*Tx) ([]byte, error) { return nil, nil }); err != nil {
			t.Fatal(err)
		}
	}
	count := func() string { return scalar(t, f.d.conn, "SELECT count(*) FROM _state_receipts") }
	before := count()
	c := commit(5000)
	binary.BigEndian.PutUint64(c.ID[:], 5000)
	c.FloorMs = 1199 // receipts 100..1199 qualify: 1100 rows, 1000 deleted
	f.d.Mutate(c, func(*Tx) ([]byte, error) { return nil, nil })
	if b, a := before, count(); fmt.Sprint(mustInt(b)-1000+1) != a {
		t.Fatalf("pruned %s -> %s, want 1000 fewer plus the new receipt", b, a)
	}
	c = commit(5001)
	binary.BigEndian.PutUint64(c.ID[:], 5001)
	c.FloorMs = 3 // behind the stored floor
	f.d.Mutate(c, func(*Tx) ([]byte, error) { return nil, nil })
	if m, _ := f.d.Meta(); m.FloorMs != 1199 {
		t.Fatalf("floor moved back to %d", m.FloorMs)
	}
	if _, ok, _ := f.d.Receipt(opID(1300)); ok {
		t.Fatal("unexpected receipt")
	}
	if got := scalar(t, f.d.conn, "SELECT count(*) FROM _state_receipts WHERE operation_id < x'00000000000004b0'"); got != "0" {
		t.Fatalf("%s receipts at or below the floor remain after a second prune", got)
	}
}

func mustInt(s string) int {
	var n int
	fmt.Sscan(s, &n)
	return n
}

// TestAutoRollbackCannotCommit: SQLite rolls the whole library transaction
// back by itself on SQLITE_FULL without a statement journal and on an
// interrupted write. A callback that swallows the error and keeps writing
// must not commit: its later statements run in autocommit, where the commit
// hook refuses them, and the receipt update finds no row.
func TestAutoRollbackCannotCommit(t *testing.T) {
	f := newFixture(t, 40)
	f.mutate(t, "CREATE TABLE t(v BLOB)")
	f.publish(t, true)
	cases := map[string]func(*Tx) error{
		"full": func(tx *Tx) error {
			_, err := tx.Exec(bg, "INSERT INTO t VALUES (zeroblob(500000))")
			if !Full(err) {
				t.Errorf("page limit error %v is not Full", err)
			}
			return err
		},
		"interrupt": func(tx *Tx) error {
			ctx, cancel := context.WithTimeout(bg, 20*time.Millisecond)
			defer cancel()
			_, err := tx.Exec(ctx, `INSERT INTO t SELECT x FROM (WITH RECURSIVE r(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM r)
				SELECT x FROM r) WHERE x < 0`)
			return err
		},
	}
	for name, fail := range cases {
		for _, abort := range []error{nil, errors.New("abort")} {
			f.n++
			var later error
			_, _, err := f.d.Mutate(commit(f.n), func(tx *Tx) ([]byte, error) {
				if err := fail(tx); err == nil {
					t.Errorf("%s: statement succeeded", name)
				} else {
					t.Logf("%s: %v", name, err)
				}
				_, later = tx.Exec(bg, "INSERT INTO t VALUES (x'01')")
				return nil, abort
			})
			t.Logf("%s: write after the rollback: %v; mutation: %v", name, later, err)
			if err == nil || later == nil {
				t.Errorf("%s: committed after SQLite rolled the transaction back", name)
			}
			if abort != nil && err != abort { // the rollback already happened: not a cleanup failure
				t.Errorf("%s: callback error changed to %v", name, err)
			}
			if m, _ := f.d.Meta(); m.Sequence != 1 {
				t.Fatalf("%s: sequence %d", name, m.Sequence)
			}
			if got := scalar(t, f.d.conn, "SELECT count(*) FROM t"); got != "0" {
				t.Fatalf("%s: %s rows escaped the rolled-back transaction", name, got)
			}
		}
	}
	// The WAL holds nothing committed beyond the published image.
	f.mutate(t, "INSERT INTO t VALUES (1)")
	f.publish(t, false)
	f.restore(t)
}

func TestReturningAndBlobLimit(t *testing.T) {
	f := newFixture(t, 2000)
	f.mutate(t, "CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB)")
	_, _, err := f.d.Mutate(commit(20), func(tx *Tx) ([]byte, error) {
		// Reading one row of three still applies all three inserts.
		var first int
		err := tx.Query(bg, "INSERT INTO t(v) VALUES (x'01'), (x'02'), (x'03') RETURNING id", nil, func(r *sql.Rows) error {
			r.Next()
			return r.Scan(&first)
		})
		if err != nil || first != 1 {
			return nil, fmt.Errorf("returning: %d %v", first, err)
		}
		// The 1 MiB limit bounds values and whole rows (SQLITE_LIMIT_LENGTH).
		if _, err := tx.Exec(bg, "INSERT INTO t(v) VALUES (?)", make([]byte, valueBytes-64)); err != nil {
			return nil, fmt.Errorf("value just below 1 MiB refused: %v", err)
		}
		if _, err := tx.Exec(bg, "INSERT INTO t(v) VALUES (?)", make([]byte, valueBytes+1)); err == nil {
			return nil, errors.New("value above 1 MiB accepted")
		}
		if _, err := tx.Exec(bg, "INSERT INTO t(v) VALUES (zeroblob(?))", valueBytes+1); err == nil {
			return nil, errors.New("zeroblob above 1 MiB accepted")
		}
		if _, err := tx.Exec(bg, "SELECT '"+strings.Repeat("x", valueBytes)+"'"); err == nil {
			return nil, errors.New("SQL text above 1 MiB accepted")
		}
		return nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := scalar(t, f.d.conn, "SELECT count(*) FROM t"); got != "4" {
		t.Fatalf("%s rows", got)
	}
	f.publish(t, true)
	f.restore(t)
}

// TestScopeRace runs a leaked handle against the end of its callback: every
// call either completes inside the scope or fails with ErrScope; none runs
// in library mode.
func TestScopeRace(t *testing.T) {
	f := newFixture(t, 1000)
	f.mutate(t, "CREATE TABLE t(v)")
	for i := uint64(0); i < 50; i++ {
		var wg sync.WaitGroup
		f.d.Mutate(commit(100+i), func(tx *Tx) ([]byte, error) {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					_, err := tx.Exec(bg, "INSERT INTO _state_meta SELECT * FROM _state_meta")
					if err == ErrScope {
						return
					}
					if err == nil {
						t.Error("leaked handle wrote library metadata")
						return
					}
				}
			}()
			time.Sleep(time.Millisecond)
			return nil, nil
		})
		wg.Wait()
	}
	if got := scalar(t, f.d.conn, "SELECT count(*) FROM _state_meta"); got != "1" {
		t.Fatalf("%s meta rows", got)
	}
}

// TestSecureDelete: a deleted row's bytes leave the image at the commit that
// deletes it: they are in neither the checkpointed file, that commit's delta,
// nor a fresh snapshot (secure_delete=FAST with auto_vacuum=FULL).
func TestSecureDelete(t *testing.T) {
	f := newFixture(t, head.MaxPages)
	f.mutate(t, "CREATE TABLE t(k INTEGER PRIMARY KEY, v BLOB)")
	f.publish(t, true)
	secret := make([]byte, 600)
	crand.Read(secret)
	for i := range 20 { // the secret between neighbors on the same pages
		if i == 10 {
			f.mutate(t, "INSERT INTO t VALUES (100, ?)", secret)
		}
		f.mutate(t, "INSERT INTO t VALUES (?, randomblob(600))", 200+i)
	}
	f.publish(t, false)
	f.mutate(t, "DELETE FROM t WHERE k = 100")
	f.publish(t, false)
	file, err := os.ReadFile(f.d.path)
	if err != nil {
		t.Fatal(err)
	}
	var snap bytes.Buffer
	if _, err := f.d.Snapshot(&snap); err != nil {
		t.Fatal(err)
	}
	for name, b := range map[string][]byte{"file": file, "delta": f.objs[len(f.objs)-1], "snapshot": snap.Bytes()} {
		if bytes.Contains(b, secret[:64]) {
			t.Errorf("deleted bytes still in the %s", name)
		}
	}
}

// TestReceiptCost: a receipt costs its share of a leaf page (rows of result +
// ~80 bytes packed whole into 4,061 bytes) plus its operation-ID index entry,
// with no overflow page up to ~3.9 KiB (format 1 receipts are a rowid table;
// the earlier WITHOUT ROWID layout cost 4,686 bytes for any result from ~940
// bytes to 4 KiB).
func TestReceiptCost(t *testing.T) {
	for _, size := range []int{0, 256, 1024, 3900} {
		f := newFixture(t, head.MaxPages)
		size0 := f.d.Bytes()
		const n = 400
		for range n {
			f.n++
			if _, _, err := f.d.Mutate(commit(f.n), func(*Tx) ([]byte, error) { return make([]byte, size), nil }); err != nil {
				t.Fatal(err)
			}
		}
		f.publish(t, true)
		per := float64(f.d.Bytes()-size0) / n
		t.Logf("result %4d B: %.0f B per receipt", size, per)
		if want := 4096/float64(4061/(size+80)) + 60; per > want {
			t.Errorf("result %d B: %.0f B per receipt, want at most %.0f", size, per, want)
		}
	}
}

// TestOldReceiptsLayoutRejected: an image whose library tables are not the
// format 1 DDL (here the earlier WITHOUT ROWID receipts) fails check, so an
// archive in another layout cannot be imported or activated.
func TestOldReceiptsLayoutRejected(t *testing.T) {
	path := filepath.Join(t.TempDir(), "old")
	raw := sql.OpenDB(connector{plain.sqlite, fileDSN(path, "rwc")})
	ns, inc := head.NewID(), head.NewID()
	for _, q := range []string{"PRAGMA auto_vacuum=FULL", "PRAGMA journal_mode=WAL", reservedSQL[0],
		`CREATE TABLE _state_receipts(operation_id BLOB PRIMARY KEY, input_hash BLOB NOT NULL,
  result BLOB NOT NULL, sequence INTEGER NOT NULL) STRICT, WITHOUT ROWID`} {
		if _, err := raw.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := raw.Exec("INSERT INTO _state_meta VALUES (1, ?, 'key', ?, 1, 0, 0)", ns[:], inc[:]); err != nil {
		t.Fatal(err)
	}
	raw.Close()
	d, err := open(bg, plain, path, head.MaxPages)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Discard()
	if err := d.check(&head.Head{Namespace: ns, Key: "key", Incarnation: inc, Schema: 1}, true); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("old receipts layout: %v, want ErrCorrupt", err)
	}
}

func TestTempPrepareAndCatchUp(t *testing.T) {
	f := newFixture(t, 4000)
	f.mutate(t, "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
	f.publish(t, true)
	// Temp table + temp trigger + prepared statement inside Mutate, cleaned up on exit.
	f.n++
	if _, _, err := f.d.Mutate(commit(f.n), func(tx *Tx) ([]byte, error) {
		if _, err := tx.Exec(bg, `CREATE TEMP TABLE inc(id INTEGER PRIMARY KEY, v TEXT);
			CREATE TEMP TABLE log(id INTEGER);
			CREATE TEMP TRIGGER tr AFTER INSERT ON main.t BEGIN INSERT INTO temp.log VALUES(NEW.id); END`); err != nil {
			return nil, err
		}
		st, err := tx.Prepare(bg, "INSERT INTO temp.inc VALUES(?, ?)")
		if err != nil {
			return nil, err
		}
		for i := 1; i <= 5; i++ {
			if _, err := st.Exec(bg, i, fmt.Sprintf("v%d", i)); err != nil {
				return nil, err
			}
		}
		if _, err := tx.Exec(bg, "INSERT INTO main.t SELECT id, v FROM temp.inc"); err != nil {
			return nil, err
		}
		var n int
		if err := tx.Query(bg, "SELECT count(*) FROM temp.log", nil, func(r *sql.Rows) error {
			r.Next()
			return r.Scan(&n)
		}); err != nil || n != 5 {
			return nil, fmt.Errorf("temp trigger count %d: %v", n, err)
		}
		return nil, nil
	}); err != nil {
		t.Fatal(err)
	}
	// Temp objects must not survive past Mutate.
	var tempCount int
	if err := f.d.conn.QueryRowContext(bg, "SELECT count(*) FROM sqlite_temp_schema WHERE name NOT GLOB 'sqlite_*'").Scan(&tempCount); err != nil || tempCount != 0 {
		t.Fatalf("temp objects left after Mutate: %d (%v)", tempCount, err)
	}
	f.publish(t, false)
	// Restore at seq 2, then apply seq 3 delta in place with CatchUp + concurrent ReadConcurrent.
	r := f.restore(t)
	f.mutate(t, "UPDATE t SET v = 'updated' WHERE id = 3")
	f.publish(t, false)
	deltaRef := f.head.Deltas[len(f.head.Deltas)-1]
	deltaObj := f.objs[len(f.objs)-1]
	if _, err := CheckObjects([]head.Ref{deltaRef}, readers([][]byte{deltaObj})); err != nil {
		t.Fatal(err)
	}
	if _, err := r.CatchUp(bg, 4000, &f.head, []head.Ref{deltaRef}, readers([][]byte{deltaObj})); err != nil {
		t.Fatalf("CatchUp: %v", err)
	}
	var got string
	if _, err := r.ReadConcurrent(bg, func(v *View) ([]byte, error) {
		return nil, v.Query(bg, "SELECT v FROM t WHERE id = 3", nil, func(rs *sql.Rows) error {
			rs.Next()
			return rs.Scan(&got)
		})
	}); err != nil || got != "updated" {
		t.Fatalf("ReadConcurrent after CatchUp: %q (%v)", got, err)
	}
}
