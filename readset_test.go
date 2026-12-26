package garden

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// setFixture creates n entities e0..: kv holds one row (id, e<i>).
func setFixture(t *testing.T, n *Node, count int) []Member {
	t.Helper()
	ms := make([]Member, count)
	for i := range ms {
		ref := mustCreate(t, n, fmt.Sprintf("e%d", i), nil)
		if _, err := n.Update(bg, ref, newReq(t, "seed", 1), put("id", fmt.Sprintf("e%d", i))); err != nil {
			t.Fatal(err)
		}
		ms[i] = Member{ref, 1}
	}
	n.wg.Wait()
	return ms
}

func text(q string, args ...any) func(*View) ([]byte, error) {
	return func(v *View) ([]byte, error) {
		var s string
		err := v.QueryRow(bg, q, args, &s)
		return []byte(s), err
	}
}

// readSet retries CodeUnavailable: a member activating or mid-publication.
func readSet(t *testing.T, n *Node, ms map[string]Member, maxAge time.Duration, fn func(*View) ([]byte, error)) Result {
	t.Helper()
	for end := time.Now().Add(20 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		res, err := n.ReadSet(bg, ms, maxAge, fn)
		if err == nil {
			return res
		}
		if _, ok := hasCode(err, CodeUnavailable); !ok || time.Now().After(end) {
			t.Fatalf("ReadSet: %v (%v)", err, errors.Unwrap(err))
		}
	}
}

func TestReadSet(t *testing.T) {
	n := testNode(t, newStore(t), "a", nil)
	es := setFixture(t, n, 10)
	reads := n.Stats().Reads
	for _, count := range []int{1, 2, 3, 10} {
		ms, union, join, want := map[string]Member{}, []string{}, "", ""
		for i := range count {
			a := fmt.Sprintf("M_%d", i)
			ms[a] = es[i]
			union = append(union, "SELECT v FROM "+a+".kv")
			want += fmt.Sprintf("e%d", i)
			if join += " JOIN " + a + ".kv USING (k)"; i == 0 {
				join = a + ".kv"
			}
		}
		res := readSet(t, n, ms, time.Minute, text("SELECT group_concat(v, '') FROM (SELECT v FROM ("+strings.Join(union, " UNION ALL ")+") ORDER BY v)"))
		if string(res.Value) != want || res.Version != (Version{}) || res.Syncing || res.Stale > time.Minute {
			t.Fatalf("union of %d: %q %+v", count, res.Value, res)
		}
		if res = readSet(t, n, ms, time.Minute, text("SELECT count(*) || k FROM "+join)); string(res.Value) != "1id" {
			t.Fatalf("join of %d: %q", count, res.Value)
		}
	}
	if got := n.Stats().Reads - reads; got != 8 {
		t.Fatalf("8 ReadSets counted as %d reads", got)
	}
	// SQLite compares aliases without case, whatever case attached them.
	mixed := map[string]Member{"M_0": es[0]}
	for _, q := range []string{"SELECT v FROM m_0.kv", "SELECT v FROM M_0.kv", "SELECT 'e0' FROM pragma_table_info('kv', 'M_0') LIMIT 1"} {
		if res := readSet(t, n, mixed, time.Minute, text(q)); string(res.Value) != "e0" {
			t.Fatalf("%s: %q", q, res.Value)
		}
	}
	for _, q := range []string{"SELECT key FROM m_0._state_meta", "SELECT key FROM M_0._state_meta"} {
		if _, err := n.ReadSet(bg, mixed, time.Minute, text(q)); err == nil || !strings.Contains(err.Error(), "prohibited") {
			t.Fatalf("%s: %v", q, err)
		}
	}
	// One entity under two aliases.
	if res := readSet(t, n, map[string]Member{"x": es[0], "y": es[0]}, time.Minute, text("SELECT x.kv.v || y.kv.v FROM x.kv, y.kv")); string(res.Value) != "e0e0" {
		t.Fatalf("one entity twice: %q", res.Value)
	}
	// A callback's own error passes through, and its handle dies with it.
	boom := errors.New("boom")
	var kept *View
	if _, err := n.ReadSet(bg, map[string]Member{"a": es[0]}, time.Minute, func(v *View) ([]byte, error) { kept = v; return nil, boom }); err != boom {
		t.Fatalf("callback error: %v", err)
	}
	if kept.Query(bg, "SELECT 1", nil, nil) == nil {
		t.Fatal("the View outlived its callback")
	}
	// A panic releases every member; no handle on the files is left to count up.
	func() {
		defer func() { recover() }()
		n.ReadSet(bg, map[string]Member{"a": es[0], "b": es[1]}, time.Minute, func(*View) ([]byte, error) { panic("boom") })
	}()
	for i := range 2 {
		ctx, cancel := context.WithTimeout(bg, 5*time.Second)
		if _, err := n.Update(ctx, es[i].Ref, newReq(t, "after", 1), put("after", "1")); err != nil {
			t.Fatalf("update after a panic: %v", err)
		}
		cancel()
	}
}

// TestReadSetLeavesNoHandle: descriptors and maps of a member's file do not
// add up over calls, and none survives the entity's eviction. SQLite itself
// parks one descriptor per file while the entity's own connection holds POSIX
// locks on it, since closing it would drop them; it reuses that one.
func TestReadSetLeavesNoHandle(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("reads /proc/self/fd")
	}
	n := testNode(t, newStore(t), "a", func(l *Limits) { l.MmapBytes = 1 << 20 })
	es := setFixture(t, n, 2)
	ms := map[string]Member{"a": es[0], "b": es[1]}
	open := func() (k int) {
		fds, _ := os.ReadDir("/proc/self/fd")
		for _, fd := range fds {
			if to, _ := os.Readlink("/proc/self/fd/" + fd.Name()); strings.HasPrefix(to, n.dir) && strings.Contains(to, ".db") {
				k++
			}
		}
		maps, _ := os.ReadFile("/proc/self/maps")
		return k + strings.Count(string(maps), n.dir)
	}
	q := text("SELECT a.kv.v || b.kv.v FROM a.kv, b.kv")
	before := open()
	readSet(t, n, ms, time.Minute, q)
	once := open()
	for range 30 {
		readSet(t, n, ms, time.Minute, q)
	}
	if again := open(); again != once {
		t.Fatalf("%d handles before, %d after one ReadSet, %d after 31", before, once, again)
	}
	for _, m := range es {
		if err := n.Evict(bg, m.Ref); err != nil {
			t.Fatal(err)
		}
	}
	if left := open(); left != 0 {
		t.Fatalf("%d handles left after eviction", left)
	}
	t.Logf("handles: %d before, %d after", before, once)
}

func TestReadSetInvalid(t *testing.T) {
	n := testNode(t, newStore(t), "a", nil)
	m := Member{Ref{"k", [16]byte{1}}, 1}
	ok := func(*View) ([]byte, error) { t.Error("callback ran"); return nil, nil }
	eleven := map[string]Member{}
	for i := range 11 {
		eleven[fmt.Sprintf("m%d", i)] = m
	}
	for name, ms := range map[string]map[string]Member{
		"none": {}, "nil": nil, "eleven": eleven, "main": {"main": m}, "MAIN": {"MAIN": m}, "temp": {"Temp": m},
		"empty alias": {"": m}, "injection": {`a"; DROP TABLE kv; --`: m}, "digit": {"1a": m}, "dot": {"a.b": m},
		"newline": {"a\n": m}, "not ascii": {"é": m}, "long": {strings.Repeat("a", 65): m}, "same alias": {"a": m, "A": m},
		"empty key": {"a": {Ref{"", m.Ref.Incarnation}, 1}}, "two incarnations": {"a": m, "b": {Ref{"k", [16]byte{2}}, 1}},
	} {
		if _, err := n.ReadSet(bg, ms, time.Minute, ok); err == nil {
			t.Errorf("%s: accepted", name)
		} else if _, is := hasCode(err, CodeInvalidArgument); !is {
			t.Errorf("%s: %v", name, err)
		}
	}
	one := map[string]Member{"a": m}
	_, err := n.ReadSet(bg, one, 0, ok)
	wantCode(t, err, CodeInvalidArgument)
	_, err = n.ReadSet(bg, one, time.Minute, nil)
	wantCode(t, err, CodeInvalidArgument)
	_, err = n.ReadSet(nil, one, time.Minute, ok) //nolint:staticcheck // a nil context is the case under test
	wantCode(t, err, CodeInvalidArgument)
	n.Close(bg)
	_, err = n.ReadSet(bg, one, time.Minute, ok)
	wantCode(t, err, CodeClosed)
}

// TestReadSetReadOnly: application SQL reaches the members' tables and
// nothing else, and changes nothing.
func TestReadSetReadOnly(t *testing.T) {
	n := testNode(t, newStore(t), "a", nil)
	es := setFixture(t, n, 2)
	b, err := n.PutBlob(bg, es[1].Ref, strings.NewReader("bytes"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := n.Update(bg, es[1].Ref, newReq(t, "more", 1), func(tx *Tx) ([]byte, error) {
		_, err := tx.Exec(bg, `CREATE VIRTUAL TABLE docs USING fts5(body); INSERT INTO docs VALUES ('the quick fox');
			CREATE VIRTUAL TABLE box USING rtree(id, x0, x1); INSERT INTO box VALUES (1, 0, 1);
			CREATE VIEW vw AS SELECT * FROM _state_meta`)
		return nil, errors.Join(err, tx.SetFile("f", &b))
	}); err != nil {
		t.Fatal(err)
	}
	n.wg.Wait()
	ms := map[string]Member{"a": es[0], "b": es[1]}
	outside := t.TempDir() + "/x.db"
	refused := regexp.MustCompile("not authorized|authorization denied|prohibited|readonly|may not be modified")
	for _, q := range []string{
		"INSERT INTO a.kv VALUES ('x', 'y')", "UPDATE a.kv SET v = 'y'", "DELETE FROM b.kv", "CREATE TABLE a.t(x)", "CREATE TABLE t(x)",
		"CREATE TEMP TABLE t(x)", "DROP TABLE a.kv", "ALTER TABLE a.kv RENAME TO z", "CREATE INDEX a.i ON kv(v)",
		"INSERT INTO b.docs VALUES ('x')", "INSERT INTO b.box VALUES (2, 0, 1)", "DELETE FROM b.box_node", "UPDATE b._state_blobs SET name = 'g'",
		"ATTACH DATABASE '" + outside + "' AS c", "ATTACH ':memory:' AS c", "DETACH DATABASE a", "VACUUM a INTO '" + outside + "'",
		"SELECT * FROM a._state_meta", "SELECT * FROM a._state_receipts", "SELECT * FROM b._state_meta", "SELECT * FROM b._STATE_RECEIPTS",
		"SELECT * FROM _state_meta", `SELECT * FROM "b"."_state_meta"`, "SELECT * FROM b.vw", "SELECT (SELECT sequence FROM b._state_meta)",
		"SELECT * FROM a.kv UNION ALL SELECT key, key FROM b._state_meta", "PRAGMA a.table_info(_state_meta)",
		"SELECT * FROM pragma_table_info('_state_meta', 'a')", "SELECT * FROM pragma_database_list",
		"SELECT * FROM sqlite_dbpage('a')", "SELECT * FROM dbstat('a')",
		"PRAGMA query_only=0", "PRAGMA a.journal_mode=DELETE", "PRAGMA a.wal_checkpoint", "PRAGMA a.user_version=7", "PRAGMA writable_schema=1",
		"BEGIN", "BEGIN IMMEDIATE", "COMMIT", "SAVEPOINT s", "SELECT load_extension('x')",
	} {
		_, err := n.ReadSet(bg, ms, time.Minute, func(v *View) ([]byte, error) {
			return nil, v.Query(bg, q, nil, func(r *sql.Rows) error {
				for r.Next() {
				}
				return r.Err()
			})
		})
		if err == nil {
			t.Errorf("allowed: %s", q)
		} else if !refused.MatchString(err.Error()) {
			t.Errorf("%s: failed for another reason: %v", q, err)
		}
	}
	if _, err := os.Stat(outside); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a file appeared: %v", err)
	}
	for q, want := range map[string]string{
		"SELECT a.kv.v || (SELECT v FROM b.kv WHERE k = 'id') FROM a.kv":                      "e0e1",
		"SELECT body FROM b.docs WHERE docs MATCH 'quick'":                                    "the quick fox",
		"SELECT id FROM b.box WHERE x0 < 0.5":                                                 "1",
		"SELECT name || size FROM b._state_blobs":                                             "f5",
		"SELECT count(*) FROM pragma_table_info('kv', 'a')":                                   "2",
		"SELECT group_concat(name) FROM (SELECT name FROM b.sqlite_schema WHERE name = 'kv')": "kv",
	} {
		if res := readSet(t, n, ms, time.Minute, text(q)); string(res.Value) != want {
			t.Errorf("%s: %q, want %q", q, res.Value, want)
		}
	}
	_, err = n.ReadSet(bg, ms, time.Minute, func(v *View) ([]byte, error) { _, _, err := v.File(bg, "f"); return nil, err })
	wantCode(t, err, CodeInvalidArgument) // which entity's f?
}

func TestReadSetMembers(t *testing.T) {
	st := newStore(t)
	n := testNode(t, st, "a", nil)
	es := setFixture(t, n, 3)
	q := text("SELECT a.kv.v || b.kv.v FROM a.kv, b.kv")

	_, err := n.ReadSet(bg, map[string]Member{"a": es[0], "b": {es[1].Ref, 7}}, time.Minute, q)
	if e := wantCode(t, err, CodeSchemaMismatch); e.Schema != 1 || e.At != (Version{es[1].Ref.Incarnation, 2}) {
		t.Fatalf("schema mismatch %+v", e)
	}
	_, err = n.ReadSet(bg, map[string]Member{"a": es[0], "b": {Ref{"e1", [16]byte{9}}, 1}}, time.Minute, q)
	if e := wantCode(t, err, CodeIncarnationMismatch); e.Route == nil || e.Route.Ref != es[1].Ref {
		t.Fatalf("incarnation mismatch %+v", e)
	}

	_, err = n.ReadSet(bg, map[string]Member{"a": es[0], "b": {es[0].Ref, 2}}, time.Minute, q) // one entity, two schemas
	if e := wantCode(t, err, CodeSchemaMismatch); e.Schema != 1 {
		t.Fatalf("schema mismatch %+v", e)
	}

	// Cold on another Node: unavailable at once, every member activating.
	f := testNode(t, st, "f", nil)
	ms := map[string]Member{"a": es[0], "b": es[1]}
	_, err = f.ReadSet(bg, ms, time.Minute, q)
	wantCode(t, err, CodeUnavailable)
	f.wg.Wait()
	res, err := f.ReadSet(bg, ms, time.Minute, q) // one refused call started both
	if err != nil || string(res.Value) != "e0e1" {
		t.Fatalf("after warming: %q %v", res.Value, err)
	}

	// The follower's images age: a write shows up once refreshed.
	if _, err := n.Update(bg, es[1].Ref, newReq(t, "w", 1), put("id", "new")); err != nil {
		t.Fatal(err)
	}
	for end := time.Now().Add(10 * time.Second); string(res.Value) != "e0new"; time.Sleep(5 * time.Millisecond) {
		if res = readSet(t, f, ms, 20*time.Millisecond, q); time.Now().After(end) {
			t.Fatalf("the follower never caught up: %q", res.Value)
		}
	}

	// A deleted member is never served again, on the owner nor a follower.
	if err := n.Delete(bg, es[1].Ref); err != nil {
		t.Fatal(err)
	}
	for name, node := range map[string]*Node{"owner": n, "follower": f} {
		for end := time.Now().Add(10 * time.Second); ; time.Sleep(5 * time.Millisecond) {
			_, err := node.ReadSet(bg, ms, 20*time.Millisecond, q)
			if _, ok := hasCode(err, CodeUnavailable); ok {
				break
			}
			if err != nil || time.Now().After(end) {
				t.Fatalf("%s: deleted member: %v", name, err)
			}
		}
	}
}

// TestReadSetStress races ReadSets over the same entities in both orders
// with updates, stale reads, catch-ups on a follower and evictions by a node
// too small for all of them. Each entity's two rows always agree, so a torn
// image shows; a deadlock hits the deadline.
func TestReadSetStress(t *testing.T) {
	st := newStore(t)
	owner := testNode(t, st, "owner", nil)
	small := testNode(t, st, "small", func(l *Limits) { l.ResidentEntities = 2 })
	es := setFixture(t, owner, 3)
	pair := func(v int) func(*Tx) ([]byte, error) {
		return func(tx *Tx) ([]byte, error) {
			_, err := tx.Exec(bg, "INSERT OR REPLACE INTO kv VALUES ('p', ?), ('q', ?)", v, v)
			return nil, err
		}
	}
	for _, m := range es {
		if _, err := owner.Update(bg, m.Ref, newReq(t, "p", 1), pair(0)); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(bg, 60*time.Second)
	defer cancel()
	stop := time.Now().Add(3 * time.Second)
	const torn = "SELECT count(*) FROM %s.kv p JOIN %s.kv q ON p.k = 'p' AND q.k = 'q' WHERE p.v <> q.v"
	var wg sync.WaitGroup
	var mu sync.Mutex
	served := map[*Node]int{}
	loop := func(f func() error) {
		wg.Go(func() {
			for time.Now().Before(stop) {
				if err := f(); err != nil {
					if _, ok := hasCode(err, CodeUnavailable, CodeCapacity); !ok || ctx.Err() != nil {
						t.Errorf("%v (%v)", err, errors.Unwrap(err))
						return
					}
					time.Sleep(time.Millisecond)
				}
			}
		})
	}
	for _, n := range []*Node{owner, small} {
		for _, o := range [][2]int{{0, 1}, {1, 0}, {1, 2}, {2, 0}} {
			ms := map[string]Member{"a": es[o[0]], "b": es[o[1]]}
			loop(func() error {
				res, err := n.ReadSet(ctx, ms, 10*time.Millisecond, text("SELECT ("+fmt.Sprintf(torn, "a", "a")+") + ("+fmt.Sprintf(torn, "b", "b")+")"))
				if err == nil {
					if string(res.Value) != "0" {
						return errors.New("torn read")
					}
					mu.Lock()
					served[n]++
					mu.Unlock()
				}
				return err
			})
		}
		loop(func() error {
			_, err := n.ReadStale(ctx, es[rand.IntN(3)].Ref, 1, 10*time.Millisecond, func(v *View) ([]byte, error) { return nil, nil })
			return err
		})
	}
	for i, m := range es {
		v := 0
		loop(func() error {
			v++
			id, _ := NewMutationID(time.Now())
			_, err := owner.Update(ctx, m.Ref, Request{ID: id, Hash: [32]byte{1, byte(i)}, Schema: 1}, pair(v))
			time.Sleep(2 * time.Millisecond)
			return err
		})
	}
	loop(func() error {
		time.Sleep(50 * time.Millisecond)
		return small.Evict(ctx, es[rand.IntN(3)].Ref)
	})
	wg.Wait()
	if ctx.Err() != nil {
		t.Fatal("deadlock: the deadline passed")
	}
	if served[owner] == 0 || served[small] == 0 {
		t.Fatalf("served %d on the owner, %d on the small node", served[owner], served[small])
	}
	t.Logf("served %d on the owner, %d on the small node", served[owner], served[small])
}

// TestReadSetLockOrder: under constant writer pressure on both entities (a
// waiting writer blocks new readers), ReadSets naming them in either order
// all finish. Taking the locks in any order but the keys' deadlocks here.
func TestReadSetLockOrder(t *testing.T) {
	n := testNode(t, newStore(t), "a", nil)
	es := setFixture(t, n, 2)
	stop := time.Now().Add(time.Second)
	var wg sync.WaitGroup
	for _, m := range es {
		n.mu.Lock()
		e := n.entities[m.Ref.Key]
		n.mu.Unlock()
		wg.Go(func() {
			for time.Now().Before(stop) {
				e.rw.Lock()
				e.rw.Unlock()
			}
		})
	}
	for i := range 8 {
		ms := map[string]Member{"a": es[i%2], "b": es[1-i%2]}
		wg.Go(func() {
			for time.Now().Before(stop) {
				ctx, cancel := context.WithTimeout(bg, 10*time.Second)
				_, err := n.ReadSet(ctx, ms, time.Minute, text("SELECT a.kv.v || b.kv.v FROM a.kv, b.kv"))
				cancel()
				if err != nil {
					t.Errorf("%v (%v)", err, errors.Unwrap(err))
					return
				}
			}
		})
	}
	wg.Wait()
}

// TestReadSetCapacity: a set the node could never hold is refused at once and
// activates nothing; one entity under several aliases counts once.
func TestReadSetCapacity(t *testing.T) {
	st := newStore(t)
	es := setFixture(t, testNode(t, st, "a", nil), 2)
	f := testNode(t, st, "f", func(l *Limits) { l.ResidentEntities = 1 })
	_, err := f.ReadSet(bg, map[string]Member{"a": es[0], "b": es[1]}, time.Minute, text("SELECT 1"))
	wantCode(t, err, CodeCapacity)
	f.mu.Lock()
	pinned := len(f.entities)
	f.mu.Unlock()
	if pinned != 0 {
		t.Fatalf("%d entities pinned by a refused set", pinned)
	}
	if res := readSet(t, f, map[string]Member{"a": es[0], "b": es[0]}, time.Minute, text("SELECT a.kv.v || b.kv.v FROM a.kv, b.kv")); string(res.Value) != "e0e0" {
		t.Fatalf("one entity twice: %q", res.Value)
	}
}

// TestReadSetUnknownAge: a warm image not yet checked against its head has no
// known age. ReadStale and ReadSet both say so, and one such member is enough;
// the age is known again once the check went through.
func TestReadSetUnknownAge(t *testing.T) {
	st, dir := newStore(t), t.TempDir()
	n := warmNode(t, st, "a", dir, nil)
	es := setFixture(t, n, 2)
	if err := n.Close(bg); err != nil {
		t.Fatal(err)
	}
	// The gate has one slot per recovery. Reserving one default slot
	// would leave seven free to validate e1 before the second read.
	n = warmNode(t, st, "a", dir, func(l *Limits) { l.Recoveries = 1 })
	readAll(t, n, es[0].Ref) // proves e0 only
	n.verifyWarm.Lock()      // holds back the check of e1
	ms := map[string]Member{"a": es[0], "b": es[1]}
	q := text("SELECT a.kv.v || b.kv.v FROM a.kv, b.kv")
	res, err := n.ReadSet(bg, ms, time.Hour, q)
	if err != nil || string(res.Value) != "e0e1" || res.Stale != math.MaxInt64 || res.Syncing {
		t.Fatalf("unproven member: %+v %v", res, err)
	}
	one, err := n.ReadStale(bg, es[1].Ref, 1, time.Hour, text("SELECT v FROM kv"))
	if err != nil || one.Stale != math.MaxInt64 || one.Syncing {
		t.Fatalf("unproven image: %+v %v", one, err)
	}
	if one, err = n.ReadStale(bg, es[0].Ref, 1, time.Hour, text("SELECT v FROM kv")); err != nil || one.Stale > time.Minute {
		t.Fatalf("proven image: %+v %v", one, err)
	}
	n.verifyWarm.Unlock()
	for end := time.Now().Add(10 * time.Second); res.Stale > time.Minute; time.Sleep(5 * time.Millisecond) {
		if res = readSet(t, n, ms, time.Hour, q); time.Now().After(end) {
			t.Fatalf("never proven: %+v", res)
		}
	}
}

// TestReadSetUnattachable: SQLite loads no schema under an alias if a view or
// trigger in it names main. That is a property of the entity, not an outage.
func TestReadSetUnattachable(t *testing.T) {
	n := testNode(t, newStore(t), "a", nil)
	es := setFixture(t, n, 3)
	for i, ddl := range []string{"CREATE VIEW vw AS SELECT * FROM main.kv",
		"CREATE TRIGGER tr AFTER INSERT ON kv BEGIN SELECT v FROM main.kv; END"} {
		if _, err := n.Update(bg, es[i].Ref, newReq(t, "ddl", 1), func(tx *Tx) ([]byte, error) {
			_, err := tx.Exec(bg, ddl)
			return nil, err
		}); err != nil {
			t.Fatal(err)
		}
		n.wg.Wait()
		_, err := n.ReadSet(bg, map[string]Member{"good": es[2], "Bad": es[i]}, time.Minute, text("SELECT 1"))
		if e := wantCode(t, err, CodeUnsupported); !strings.HasSuffix(e.Message, ": bad") {
			t.Fatalf("the message does not name the alias: %q", e.Message)
		}
		if _, err := n.ReadStale(bg, es[i].Ref, 1, time.Minute, text("SELECT v FROM kv")); err != nil {
			t.Fatalf("alone it still reads: %v", err)
		}
	}
	readSet(t, n, map[string]Member{"good": es[2]}, time.Minute, text("SELECT v FROM good.kv"))
}

// TestReadSetCancel: ending a query's context interrupts it, and every member
// is released.
func TestReadSetCancel(t *testing.T) {
	n := testNode(t, newStore(t), "a", nil)
	es := setFixture(t, n, 2)
	ctx, cancel := context.WithTimeout(bg, 100*time.Millisecond)
	defer cancel()
	t0 := time.Now()
	_, err := n.ReadSet(ctx, map[string]Member{"a": es[0], "b": es[1]}, time.Minute, func(v *View) ([]byte, error) {
		var c int64
		err := v.QueryRow(ctx, "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) SELECT count(*) FROM c, a.kv, b.kv", nil, &c)
		return nil, err
	})
	if err == nil || ctx.Err() == nil || time.Since(t0) > 5*time.Second {
		t.Fatalf("endless query: %v after %v", err, time.Since(t0))
	}
	for _, m := range es {
		uctx, ucancel := context.WithTimeout(bg, 5*time.Second)
		if _, err := n.Update(uctx, m.Ref, newReq(t, "after", 1), put("after", "1")); err != nil {
			t.Fatalf("update after a canceled ReadSet: %v", err)
		}
		ucancel()
	}
}
