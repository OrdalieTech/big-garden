package engine

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"testing"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

// Interrupted readers may be discarded by the driver. Exercise actual
// replacement, checking query limits and authorizer state on every lease.
func TestReadPoolReplacements(t *testing.T) {
	f := newFixture(t, 512)
	f.mutate(t, "CREATE TABLE r(v INTEGER); INSERT INTO r VALUES (17)")
	ro := f.d.readPool()
	for i := range 32 {
		if _, err := f.d.ReadConcurrent(bg, func(v *View) ([]byte, error) {
			for id, want := range map[int]int{sqlite3.SQLITE_LIMIT_ATTACHED: 0, sqlite3.SQLITE_LIMIT_LENGTH: valueBytes, sqlite3.SQLITE_LIMIT_SQL_LENGTH: valueBytes} {
				if got, err := sqlite.Limit(v.conn, id, -1); err != nil || got != want {
					return nil, fmt.Errorf("limit %d = %d, want %d: %v", id, got, want, err)
				}
			}
			if err := v.Query(bg, "SELECT * FROM _state_meta", nil, nil); err == nil {
				return nil, errors.New("reserved table readable")
			}
			if err := v.Query(bg, "COMMIT", nil, nil); err == nil {
				return nil, errors.New("read committed its transaction")
			}
			ctx, cancel := context.WithCancel(bg)
			cancel()
			if err := v.Query(ctx, "SELECT v FROM r", nil, nil); !errors.Is(err, context.Canceled) {
				return nil, fmt.Errorf("cancelled query: %v", err)
			}
			var got int
			err := v.Query(bg, "SELECT v FROM r", nil, func(r *sql.Rows) error {
				if !r.Next() {
					return errors.New("missing row")
				}
				return r.Scan(&got)
			})
			if err != nil || got != 17 {
				return nil, fmt.Errorf("read %d: %v", got, err)
			}
			return nil, nil
		}); err != nil {
			t.Fatalf("lease %d: %v", i, err)
		}
		c, err := ro.Conn(bg)
		if err != nil {
			t.Fatal(err)
		}
		if err = c.Raw(func(any) error { return driver.ErrBadConn }); err != driver.ErrBadConn {
			t.Fatal(err)
		}
		_ = c.Close()
		if n := ro.Stats().OpenConnections; n != 0 {
			t.Fatalf("discard left %d connections", n)
		}
	}
}

// An interrupt may reach the driver just after SQLite started the
// transaction. An unsuccessful rollback has the same ambiguity.
type brokenBoundary struct {
	readDriver
	stmt string
}

func (b brokenBoundary) ExecContext(ctx context.Context, stmt string, args []driver.NamedValue) (driver.Result, error) {
	if stmt == b.stmt {
		if stmt == "BEGIN" {
			if _, err := b.readDriver.ExecContext(ctx, stmt, args); err != nil {
				return nil, err
			}
		}
		return nil, context.Canceled
	}
	return b.readDriver.ExecContext(ctx, stmt, args)
}

func TestReadPoolFailedBoundary(t *testing.T) {
	for _, stmt := range []string{"BEGIN", "ROLLBACK"} {
		t.Run(stmt, func(t *testing.T) {
			f := newFixture(t, 512)
			pool := f.d.readPool()
			pool.SetMaxOpenConns(1)
			read := func(*View) ([]byte, error) { return nil, nil }
			if _, err := f.d.ReadConcurrent(bg, read); err != nil {
				t.Fatal(err)
			}
			c, err := pool.Conn(bg)
			if err != nil {
				t.Fatal(err)
			}
			if err := c.Raw(func(dc any) error {
				pc := dc.(*readConn)
				pc.readDriver = brokenBoundary{pc.readDriver, stmt}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if err := c.Close(); err != nil {
				t.Fatal(err)
			}

			called := 0
			callbackErr := errors.New("reader callback")
			_, err = f.d.ReadConcurrent(bg, func(*View) ([]byte, error) {
				called++
				return nil, callbackErr
			})
			if !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			if stmt == "BEGIN" && called != 0 || stmt == "ROLLBACK" && (called != 1 || !errors.Is(err, callbackErr)) {
				t.Fatalf("callback called %d times, error %v", called, err)
			}
			if open := pool.Stats().OpenConnections; open != 0 {
				t.Fatalf("readers still open after %s failed: %d", stmt, open)
			}
			if _, err := f.d.ReadConcurrent(bg, read); err != nil {
				t.Fatalf("next reader: %v", err)
			}
		})
	}
}
