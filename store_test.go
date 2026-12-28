package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgproto3"
)

// sqliteStore opens the SQLite store at path, sealed by sealer.
func sqliteStore(t *testing.T, path, kind string, sealer Sealer) *Store {
	t.Helper()
	store, err := OpenStore(context.Background(), "file:"+path, kind, sealer, quiet)
	if err != nil {
		t.Fatal(err)
	}
	return store
}

// One process at a time holds a store: a second one waits, touching nothing,
// until the first lets it go, then holds it. Two processes on one store would
// open the same auth keys twice, and Telegram revokes a key used by two clients
// at once. Catches a second bridge that serves beside the first.
func TestOneProcessHoldsTheStore(t *testing.T) {
	defer func(retry time.Duration) { HOLD_RETRY = retry }(HOLD_RETRY)
	HOLD_RETRY = 10 * time.Millisecond
	path := filepath.Join(t.TempDir(), "gotd.db")

	first := sqliteStore(t, path, "", nil)
	opened := make(chan *Store, 1)
	go func() {
		second, err := OpenStore(context.Background(), "file:"+path, "", nil, quiet)
		if err != nil {
			t.Error(err)
		}
		opened <- second
	}()
	select {
	case second := <-opened:
		second.Close()
		t.Fatal("a second process held the store beside the first")
	case <-time.After(200 * time.Millisecond):
	}

	first.Close()
	select {
	case second := <-opened:
		second.Close()
	case <-time.After(3 * time.Second):
		t.Fatal("the second process did not hold the store once the first let it go")
	}
}

// A process waiting for the store stops waiting when it is told to stop, and
// holds nothing.
func TestAStandbyProcessStopsWhenAsked(t *testing.T) {
	defer func(retry time.Duration) { HOLD_RETRY = retry }(HOLD_RETRY)
	HOLD_RETRY = 10 * time.Millisecond
	path := filepath.Join(t.TempDir(), "gotd.db")
	first := sqliteStore(t, path, "", nil)
	defer first.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if store, err := OpenStore(ctx, "file:"+path, "", nil, quiet); err == nil {
		store.Close()
		t.Fatal("held a store another process holds")
	}
}

// The store's files are for the bridge's own user to read, though its umask lets everyone:
// the database, and what SQLite writes beside it. Catches messages and names any other
// user of the machine may read.
func TestTheStoresFilesAreItsOwnersAlone(t *testing.T) {
	defer syscall.Umask(syscall.Umask(0))
	path := filepath.Join(t.TempDir(), "gotd.db")
	store := sqliteStore(t, path, "", nil)
	defer store.Close()
	for _, name := range []string{path, path + "-wal", path + "-shm", path + ".lock"} {
		if fi, err := os.Stat(name); err != nil {
			t.Error(err)
		} else if fi.Mode().Perm() != 0o600 {
			t.Errorf("%s is %v", filepath.Base(name), fi.Mode())
		}
	}
}

// The file a DSN names is the one locked; an in-memory database is the
// process's own and needs no lock.
func TestSQLitePath(t *testing.T) {
	for dsn, want := range map[string]string{
		"file:gotd.db":                         "gotd.db",
		"file:/data/gotd.db?_pragma=x(1)":      "/data/gotd.db",
		"file:///data/gotd.db":                 "/data/gotd.db",
		"file::memory:":                        "",
		"file:shared?mode=memory&cache=shared": "",
	} {
		if got := sqlitePath(dsn); got != want {
			t.Errorf("%s: %q, want %q", dsn, got, want)
		}
	}
}

// On Postgres the hold is a session's advisory lock: a second store on the same
// database and schema waits until the first closes. Runs with TEST_POSTGRES_URL.
func TestOneProcessHoldsAPostgresStore(t *testing.T) {
	url := os.Getenv("TEST_POSTGRES_URL")
	if url == "" {
		t.Skip("TEST_POSTGRES_URL is not set")
	}
	defer func(retry time.Duration) { HOLD_RETRY = retry }(HOLD_RETRY)
	HOLD_RETRY = 10 * time.Millisecond
	first, err := OpenStore(context.Background(), url, "", nil, quiet)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if second, err := OpenStore(ctx, url, "", nil, quiet); err == nil {
		second.Close()
		t.Fatal("a second process held the store beside the first")
	}
	first.Close()
	second, err := OpenStore(context.Background(), url, "", nil, quiet)
	if err != nil {
		t.Fatal(err)
	}
	second.Close()
}

// poolerOf is the DSN of a Postgres that only says which session answers: the one session
// names, for the number of the connection that asks.
func poolerOf(t *testing.T, session func(connection int) int) string {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { listener.Close() })
	var asking sync.Mutex
	serve := func(connection int, conn net.Conn) {
		defer conn.Close()
		backend := pgproto3.NewBackend(conn, conn)
		if _, err := backend.ReceiveStartupMessage(); err != nil {
			return
		}
		backend.Send(&pgproto3.AuthenticationOk{})
		backend.Send(&pgproto3.ParameterStatus{Name: "standard_conforming_strings", Value: "on"})
		backend.Send(&pgproto3.ParameterStatus{Name: "client_encoding", Value: "UTF8"})
		backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
		for backend.Flush() == nil {
			if message, err := backend.Receive(); err != nil {
				return
			} else if _, simple := message.(*pgproto3.Query); !simple {
				return // a prepared statement, which fails there
			}
			asking.Lock()
			pid := session(connection)
			asking.Unlock()
			backend.Send(&pgproto3.RowDescription{Fields: []pgproto3.FieldDescription{{Name: []byte("pid"), DataTypeOID: 23, DataTypeSize: 4}}})
			backend.Send(&pgproto3.DataRow{Values: [][]byte{[]byte(strconv.Itoa(pid))}})
			backend.Send(&pgproto3.CommandComplete{CommandTag: []byte("SELECT 1")})
			backend.Send(&pgproto3.ReadyForQuery{TxStatus: 'I'})
		}
	}
	go func() {
		for connection := 0; ; connection++ {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go serve(connection, conn)
		}
	}()
	return fmt.Sprintf("postgres://t@%s/t?sslmode=disable", listener.Addr())
}

// Behind a pooler in transaction mode no lock lasts, whichever session it hands out, so the
// bridge does not start there, and asks for no lock, which would stay with the pooler. It
// starts where a connection has a session of its own, and its hold is gone once another
// session is behind the connection. Catches two bridges on one store, and one that answers
// 503 standby for ever to a lock nobody holds.
func TestAPoolerThatSharesItsSessionsIsRefused(t *testing.T) {
	ctx := context.Background()
	for hands, session := range map[string]func(asked int) int{
		"its only one":           func(int) int { return 11 }, // or the last one returned
		"the oldest one of two":  func(asked int) int { return 11 + asked%2 },
		"the oldest one of nine": func(asked int) int { return 11 + asked%9 },
		"one others took first":  func(asked int) int { return 11 + min(asked, 1) },
	} {
		asked := -1
		dsn := poolerOf(t, func(int) int { asked++; return session(asked) })
		store, err := OpenStore(ctx, dsn, "", nil, quiet)
		if err == nil {
			store.Close()
		}
		if !errors.Is(err, errPooled) {
			t.Errorf("one that hands out %s: %v", hands, err)
		}
	}

	var moved atomic.Int64
	db, err := sql.Open("pgx", poolerOf(t, func(connection int) int { return 11 + connection + int(moved.Load()) }))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := ownsSession(ctx, db, conn); err != nil {
		t.Errorf("one with a session for each connection: %v", err)
	}
	holder, err := sessionOf(ctx, conn)
	if err != nil {
		t.Fatal(err)
	}
	if err := holds(ctx, conn, holder); err != nil {
		t.Errorf("the session that took the lock: %v", err)
	}
	moved.Store(100)
	if err := holds(ctx, conn, holder); err == nil {
		t.Error("another session behind the connection holds the lock")
	}
}

// A process that stood still for as long as the next holder waits, by its own clock or by
// the wall's, knows as it wakes that it holds nothing, and does not ask first. One asked in
// time goes on until it is told no. Catches a process thawed beside the one that took its
// place, on the same keys for as long as an answer takes.
func TestAHolderThatStoodStillHoldsNothing(t *testing.T) {
	const every = time.Millisecond
	begun := time.Now()
	for name, stood := range map[string]func(time.Duration) time.Time{
		"frozen": begun.Add,
		"paused": func(away time.Duration) time.Time { return begun.Round(0).Add(away) }, // whose own clock stood still too
	} {
		asked, seconds := 0, 0
		clock := func() time.Time {
			if seconds++; asked == 3 {
				seconds += 9
			}
			return stood(time.Duration(seconds) * time.Second)
		}
		err := watchHold(nil, every, 9*time.Second, clock, func() error {
			if asked++; asked > 10 {
				return errors.New("it goes on asking")
			}
			return nil
		})
		if err == nil || asked != 3 {
			t.Errorf("%s: it asks %d times, and says %v", name, asked, err)
		}
	}
	if err := watchHold(nil, every, 9*time.Second, time.Now, func() error { return errors.New("no") }); err == nil {
		t.Error("told no, it holds the store still")
	}
	done := make(chan struct{})
	close(done)
	if err := watchHold(done, time.Hour, 9*time.Second, time.Now, nil); err != nil {
		t.Error(err)
	}
}

// Postgres drops the connection a hold is on, as in a failover, and hands the lock to
// whoever waits: the new holder opens nothing until the old one has stopped. A hold let
// go on purpose is taken at once. Catches two processes on every account's keys for the
// time the first takes to notice, which costs the accounts. Runs with TEST_POSTGRES_URL.
func TestAHoldThatIsLostIsNotTakenWhileItsHolderStillRuns(t *testing.T) {
	url := os.Getenv("TEST_POSTGRES_URL")
	if url == "" {
		t.Skip("TEST_POSTGRES_URL is not set")
	}
	defer func(retry, check, answer, grace time.Duration) {
		HOLD_RETRY, HOLD_CHECK, HOLD_ANSWER, HOLD_GRACE = retry, check, answer, grace
	}(HOLD_RETRY, HOLD_CHECK, HOLD_ANSWER, HOLD_GRACE)
	if HOLD_CHECK+HOLD_ANSWER >= HOLD_GRACE {
		t.Errorf("a new holder waits %s, and the old one may take %s to notice", HOLD_GRACE, HOLD_CHECK+HOLD_ANSWER)
	}
	HOLD_RETRY, HOLD_CHECK, HOLD_ANSWER, HOLD_GRACE = 10*time.Millisecond, 300*time.Millisecond, 500*time.Millisecond, 1500*time.Millisecond
	dsn := testDSN(t)
	openTestStore(t, dsn).Close()
	began := time.Now()
	first := openTestStore(t, dsn)
	if waited := time.Since(began); waited >= HOLD_GRACE {
		t.Errorf("a store let go on purpose is held after %s", waited)
	}
	opened := make(chan *Store, 1)
	go func() {
		second, err := OpenStore(context.Background(), dsn, "", nil, quiet)
		if err != nil {
			t.Error(err)
		}
		opened <- second
	}()
	time.Sleep(50 * time.Millisecond)

	admin, err := sql.Open("pgx", url)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	schema := dsn[strings.LastIndex(dsn, "=")+1:]
	if _, err := admin.Exec(`
		select pg_terminate_backend(pid) from pg_locks where locktype = 'advisory' and granted
		and objid = ((hashtext($1)::bigint + 4294967296) % 4294967296)::oid`, schema); err != nil {
		t.Fatal(err)
	}
	select {
	case <-first.Lost():
	case second := <-opened:
		second.Close()
		t.Fatal("a second process holds the store before the first knows it does not")
	case <-time.After(10 * time.Second):
		t.Fatal("the first never knows its hold is gone")
	}
	second := <-opened
	first.DB.Close()
	if second != nil {
		second.Close()
	}
}
