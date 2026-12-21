package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"syscall"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	_ "modernc.org/sqlite"
)

// schemaName is the Postgres schema the bridge's tables live in, appended to a
// DSN that names no search_path.
const schemaName = "gotd"

// Store is the bridge's durable state, on the database DATABASE_URL names, and
// it is held by one process at a time: two MTProto clients on one auth key
// earn AUTH_KEY_DUPLICATED, which revokes the session for good, so no session
// is opened before the store is held, and none survives losing it (API.md, One
// process per store).
type Store struct {
	DB      *sql.DB
	dialect string
	log     *slog.Logger
	// The clock rows are stamped with.
	now func() time.Time

	// What seals the sessions' keys, nil for none, and its kind as SEALER names
	// it, written with each sealed row: a row sealed by one kind is never handed
	// to another to open.
	sealer     Sealer
	sealerKind string

	// The exclusive hold: release lets it go; lost is closed if it goes while
	// the process runs, and the process must then stop every session at once.
	release func() error
	lost    chan struct{}
}

// HOLD_RETRY is how often a process in standby tries the hold again.
var HOLD_RETRY = 2 * time.Second

// isSQLite reports whether the DSN asks for the embedded engine. Explicit
// schemes only: a bare path is ambiguous and stays an error, so a mistyped
// Postgres DSN never silently becomes a private local database.
func isSQLite(dsn string) bool {
	for _, prefix := range []string{"file:", "sqlite:", "sqlite3:"} {
		if strings.HasPrefix(dsn, prefix) {
			return true
		}
	}
	return false
}

// OpenStore opens the store, waits until this process holds it, and makes the
// bridge's tables. While another process holds it, OpenStore waits, saying so,
// until ctx ends.
func OpenStore(ctx context.Context, databaseURL string, sealerKind string, sealer Sealer, log *slog.Logger) (*Store, error) {
	var (
		st  *Store
		err error
	)
	if isSQLite(databaseURL) {
		st, err = openSQLite(ctx, databaseURL, log)
	} else {
		st, err = openPostgres(ctx, databaseURL, log)
	}
	if err != nil {
		return nil, err
	}
	st.sealer, st.sealerKind = sealer, sealerKind
	if err := st.createTables(ctx); err != nil {
		st.Close()
		return nil, err
	}
	return st, nil
}

// Close lets the hold go and closes the database.
func (s *Store) Close() error {
	var errs []error
	if s.release != nil {
		errs = append(errs, s.release())
		s.release = nil
	}
	errs = append(errs, s.DB.Close())
	return errors.Join(errs...)
}

// Lost is closed if the hold is lost while the process runs.
func (s *Store) Lost() <-chan struct{} {
	return s.lost
}

// waitForHold tries take until it holds, or ctx ends. It says once that the
// process is in standby, and again each minute it stays there.
func waitForHold(ctx context.Context, log *slog.Logger, take func() (bool, error)) error {
	var since, said time.Time
	for {
		held, err := take()
		if err != nil {
			return err
		}
		if held {
			if !since.IsZero() {
				log.Info("holding the store", "waited", time.Since(since).Round(time.Second))
			}
			return nil
		}
		if since.IsZero() {
			since = time.Now()
		}
		if time.Since(said) >= time.Minute {
			log.Warn("standby: another process holds the store; this one serves once it holds it")
			said = time.Now()
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(HOLD_RETRY):
		}
	}
}

func openSQLite(ctx context.Context, databaseURL string, log *slog.Logger) (*Store, error) {
	// modernc.org/sqlite is pure Go on purpose: the image builds with
	// CGO_ENABLED=0 into distroless/static, which a cgo driver would break.
	dsn := strings.TrimPrefix(strings.TrimPrefix(databaseURL, "sqlite3:"), "sqlite:")
	if !strings.HasPrefix(dsn, "file:") {
		dsn = "file:" + dsn
	}

	// The hold comes first, before the database is opened at all: a process in
	// standby touches nothing of the store, not even its journal.
	release, err := holdFile(ctx, sqlitePath(dsn), log)
	if err != nil {
		return nil, err
	}

	appendParam := func(param string) {
		sep := "?"
		if strings.Contains(dsn, "?") {
			sep = "&"
		}
		dsn += sep + param
	}
	if !strings.Contains(dsn, "foreign_keys") {
		appendParam("_pragma=foreign_keys(1)")
	}
	// WAL lets the sessions' writes proceed while a read is served.
	if !strings.Contains(dsn, "journal_mode") {
		appendParam("_pragma=journal_mode(WAL)")
	}
	if !strings.Contains(dsn, "busy_timeout") {
		appendParam("_pragma=busy_timeout(5000)")
	}
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		release()
		return nil, fmt.Errorf("open database: %w", err)
	}
	// SQLite takes one writer: concurrency belongs in the bridge, not in the
	// connection count.
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxLifetime(0)
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		release()
		return nil, fmt.Errorf("open database: %w", err)
	}
	// A lock on a file cannot be lost while its descriptor is open: lost never
	// closes.
	return &Store{DB: db, dialect: "sqlite", log: log, now: time.Now, release: release, lost: make(chan struct{})}, nil
}

// sqlitePath is the file a SQLite DSN names, "" for an in-memory database.
func sqlitePath(dsn string) string {
	path, query, _ := strings.Cut(strings.TrimPrefix(dsn, "file:"), "?")
	path = strings.TrimPrefix(path, "//")
	if path == ":memory:" || strings.Contains(query, "mode=memory") {
		return ""
	}
	return path
}

// holdFile holds the SQLite store: an exclusive lock on a file beside it,
// `<path>.lock`, which the kernel lets go when the process ends however it
// ends. The lock file is never removed: a waiting process may have it open.
// An in-memory database belongs to this process alone and needs none.
func holdFile(ctx context.Context, path string, log *slog.Logger) (func() error, error) {
	if path == "" {
		return func() error { return nil }, nil
	}
	f, err := os.OpenFile(path+".lock", os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open the store's lock file: %w", err)
	}
	err = waitForHold(ctx, log, func() (bool, error) {
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return false, nil
		}
		return err == nil, err
	})
	if err != nil {
		f.Close()
		return nil, fmt.Errorf("hold the store: %w", err)
	}
	return func() error {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		return f.Close()
	}, nil
}

func openPostgres(ctx context.Context, databaseURL string, log *slog.Logger) (*Store, error) {
	dsn := databaseURL
	appendParam := func(param string) {
		sep := "?"
		if strings.Contains(dsn, "?") {
			sep = "&"
		}
		dsn += sep + param
	}
	if !strings.Contains(dsn, "search_path") {
		appendParam("search_path=" + schemaName)
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, fmt.Errorf("open database: %w", err)
	}
	db.SetMaxOpenConns(5)
	db.SetMaxIdleConns(2)
	db.SetConnMaxLifetime(30 * time.Minute)

	release, lost, err := holdAdvisory(ctx, db, log)
	if err != nil {
		db.Close()
		return nil, err
	}
	if _, err := db.ExecContext(ctx, "create schema if not exists "+schemaName); err != nil {
		release()
		db.Close()
		return nil, fmt.Errorf("create schema: %w", err)
	}
	return &Store{DB: db, dialect: "postgres", log: log, now: time.Now, release: release, lost: lost}, nil
}

// LOCK_CHECK is how often the connection holding a Postgres store is checked.
var LOCK_CHECK = 10 * time.Second

// holdAdvisory holds the Postgres store: a session-level advisory lock, keyed by
// the bridge's name and the search_path it runs on, on a connection kept for the
// process's life. Postgres lets the lock go when that connection ends, so the
// connection is checked, and lost is closed the moment it fails. A pooler in
// transaction mode hands each statement to another server session, where no
// session lock holds: the store needs a direct connection, or a pooler in
// session mode.
func holdAdvisory(ctx context.Context, db *sql.DB, log *slog.Logger) (func() error, chan struct{}, error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("hold the store: %w", err)
	}
	err = waitForHold(ctx, log, func() (bool, error) {
		var held bool
		err := conn.QueryRowContext(ctx,
			`select pg_try_advisory_lock(hashtext('open-bsp-gotd'), hashtext(current_setting('search_path')))`).Scan(&held)
		return held, err
	})
	if err != nil {
		conn.Close()
		return nil, nil, fmt.Errorf("hold the store: %w", err)
	}
	lost := make(chan struct{})
	done := make(chan struct{})
	go func() {
		for {
			select {
			case <-done:
				return
			case <-time.After(LOCK_CHECK):
			}
			check, cancel := context.WithTimeout(context.Background(), LOCK_CHECK)
			err := conn.PingContext(check)
			cancel()
			if err != nil {
				log.Error("the connection holding the store failed: the hold is gone", "error", err)
				close(lost)
				return
			}
		}
	}()
	return func() error {
		close(done)
		_, _ = conn.ExecContext(context.Background(),
			`select pg_advisory_unlock(hashtext('open-bsp-gotd'), hashtext(current_setting('search_path')))`)
		return conn.Close()
	}, lost, nil
}

// createTables makes the bridge's tables, the same on both engines but for
// how each spells bytes.
func (s *Store) createTables(ctx context.Context) error {
	bytes := "blob"
	if s.dialect == "postgres" {
		bytes = "bytea"
	}
	// Each session's keys (session_storage.go): gotd's session as a whole,
	// sealed by the kind `sealer` names, or in the clear when it names none.
	_, err := s.DB.ExecContext(ctx, `
		create table if not exists bridge_auth (
			session    text primary key,
			sealer     text not null default '',
			data       `+bytes+` not null,
			updated_at bigint not null
		)`)
	if err != nil {
		return fmt.Errorf("create bridge_auth: %w", err)
	}
	return nil
}
