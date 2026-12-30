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

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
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

	// Each session's rule, as bridge_filters keeps it (filter.go).
	filters filterCache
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
	if err := st.dropCodes(ctx); err != nil {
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

	// Whatever umask the bridge was started with, the files it makes are its own user's
	// alone: people's names and messages are in them, sealed keys or not. SQLite gives its
	// -wal and -shm, made whenever it needs them, the mode of the database.
	syscall.Umask(0o077)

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
	config, err := answeredInTime(dsn)
	if err != nil {
		return nil, fmt.Errorf("open database: %w", err)
	}
	db := stdlib.OpenDB(*config)
	db.SetMaxOpenConns(5)
	db.SetMaxIdleConns(2)
	db.SetConnMaxLifetime(30 * time.Minute)

	release, lost, err := holdAdvisory(ctx, db, log)
	if err != nil {
		db.Close()
		return nil, err
	}
	return &Store{DB: db, dialect: "postgres", log: log, now: time.Now, release: release, lost: lost}, nil
}

// Postgres lets a lock go the moment the connection holding it dies, which its holder
// only learns by asking. So each asks every HOLD_CHECK, takes no answer within
// HOLD_ANSWER for a no, and stops at once; and whoever takes a store that was not
// let go on purpose waits HOLD_GRACE before it dials anybody, for the last holder to have
// stopped: however slow the answers, a holder with no yes to what it asked in HOLD_GRACE
// less HOLD_CHECK holds nothing (watchHold). One that stood still itself stops as it wakes.
//
// Postgres does not hear of a connection that is cut without a word, and would keep its lock
// for as long as TCP keeps the connection: two hours, where nobody set less. So it is asked
// to end the hold's session after HOLD_IDLE with nothing said, and no process that has one
// is silent for as long.
var (
	HOLD_CHECK  = time.Second
	HOLD_ANSWER = 5 * time.Second
	HOLD_GRACE  = 10 * time.Second
	HOLD_IDLE   = 30 * time.Second
)

// holdAdvisory holds the Postgres store: a session-level advisory lock, keyed by
// the bridge's name and the search_path it runs on, on a connection kept for the
// process's life. Postgres lets the lock go when that connection ends, or when a pooler
// puts another session behind it, so the connection is checked, and lost is closed the
// moment it fails. bridge_hold says whether the last holder let go itself, its clients
// closed.
func holdAdvisory(ctx context.Context, db *sql.DB, log *slog.Logger) (func() error, chan struct{}, error) {
	every, answer, grace := HOLD_CHECK, HOLD_ANSWER, HOLD_GRACE
	hold, err := openHolding(ctx, db)
	if err != nil {
		return nil, nil, fmt.Errorf("hold the store: %w", err)
	}
	if err := ownsSession(ctx, db, hold); err != nil {
		hold.conn.Close()
		if errors.Is(err, errPooled) {
			return nil, nil, err
		}
		return nil, nil, fmt.Errorf("hold the store: %w", err)
	}
	// The session may be a pooler's, which lends it to somebody else next: it is left with
	// neither the lock nor the timeout.
	letGo := func(first ...string) error {
		for _, statement := range append(first, `discard all`) {
			_ = hold.exec(context.Background(), statement) // once one has no answer, the rest fail at once
		}
		return hold.conn.Close()
	}
	if err := hold.exec(ctx, fmt.Sprintf(`set idle_session_timeout = %d`, HOLD_IDLE.Milliseconds())); err != nil {
		log.Warn("a holder whose connection is cut may keep the store from everybody for hours: Postgres ends a silent session since version 14", "error", err)
	}
	hold.answer = answer
	var holder int // the session that took the lock
	err = waitForHold(ctx, log, func() (held bool, err error) {
		err = hold.ask(ctx, `
			select pg_try_advisory_lock(hashtext('open-bsp-gotd'), hashtext(current_setting('search_path'))), pg_backend_pid()`, &held, &holder)
		return held, err
	})
	if err != nil {
		letGo()
		return nil, nil, fmt.Errorf("hold the store: %w", err)
	}

	released := true
	for _, statement := range []string{
		"create schema if not exists " + schemaName,
		"create table if not exists bridge_hold (one integer primary key, released boolean not null)",
	} {
		if err = hold.exec(ctx, statement); err != nil {
			break
		}
	}
	if err == nil {
		if err = hold.ask(ctx, `select released from bridge_hold`, &released); errors.Is(err, sql.ErrNoRows) {
			err = nil
		}
	}
	if err == nil && !released {
		log.Warn("the store's last holder did not let it go: giving it time to notice", "wait", grace)
		if err = sleep(ctx, grace); err == nil {
			// It has stopped. Where its connections were cut without a word, a transaction it was
			// in the middle of is open still, and createTables would wait for it as long as TCP.
			if err := hold.exec(ctx, `
				select pg_terminate_backend(pid) from pg_stat_activity
				where state = 'idle in transaction' and usename = current_user and datname = current_database() and pid in (
					select pg_locks.pid from pg_locks join pg_class on pg_class.oid = relation
					join pg_namespace on pg_namespace.oid = relnamespace where nspname = current_schema())`); err != nil {
				log.Warn("a transaction the last holder left open may keep the store waiting", "error", err)
			}
		}
	}
	if err == nil { // which asks once more whether the hold is still there
		err = hold.exec(ctx, `
			insert into bridge_hold (one, released) values (1, false) on conflict (one) do update set released = false`)
	}
	if err != nil {
		letGo()
		return nil, nil, fmt.Errorf("hold the store: %w", err)
	}

	lost := make(chan struct{})
	done := make(chan struct{})
	checking := make(chan struct{})
	go func() {
		defer close(checking)
		if err := watchHold(done, every, grace-every, time.Now, func(by time.Time) error {
			inTime, cancel := context.WithDeadline(context.Background(), by)
			defer cancel()
			return hold.holds(inTime, holder)
		}); err != nil {
			log.Error("the hold on the store is gone", "error", err)
			close(lost)
		}
	}()
	return func() error {
		close(done)
		<-checking
		return letGo(`update bridge_hold set released = true`)
	}, lost, nil
}

// holding is a connection of the hold's: the one the store is held on, or waited for, and the
// one opened beside it to tell a pooler. Everything asked on it has answer to be answered in:
// an answer may be lost for good, and a process that has the hold to itself, or waits for it,
// ends rather than wait, to be started again.
//
// It is HOLD_ANSWER from the lock on. Nothing is held before the lock is asked for, so until
// then it is as long as a connection has to open (STORE_CONNECT): a pooler takes one in at
// once, and may have a session of the server's for it only later.
type holding struct {
	conn   *sql.Conn
	answer time.Duration
}

func openHolding(ctx context.Context, db *sql.DB) (holding, error) {
	conn, err := db.Conn(ctx)
	return holding{conn: conn, answer: STORE_CONNECT}, err
}

func (h holding) exec(ctx context.Context, statement string) error {
	ctx, enough := context.WithTimeout(ctx, h.answer)
	defer enough()
	_, err := h.conn.ExecContext(ctx, statement)
	return err
}

func (h holding) ask(ctx context.Context, query string, into ...any) error {
	ctx, enough := context.WithTimeout(ctx, h.answer)
	defer enough()
	return h.conn.QueryRowContext(ctx, query).Scan(into...)
}

// session is the Postgres session that answers the connection, by its pid. It is asked with
// the simple protocol, since a statement prepared in one session is an error in another.
func (h holding) session(ctx context.Context) (pid int, err error) {
	ctx, enough := context.WithTimeout(ctx, h.answer)
	defer enough()
	err = h.conn.QueryRowContext(ctx, `select pg_backend_pid()`, pgx.QueryExecModeSimpleProtocol).Scan(&pid)
	return pid, err
}

// holds answers nil while holder, the session that took the lock, is the one behind the
// connection.
func (h holding) holds(ctx context.Context, holder int) error {
	pid, err := h.session(ctx)
	if err == nil && pid != holder {
		err = fmt.Errorf("its connection is on another Postgres session, %d, than the one that took the lock, %d", pid, holder)
	}
	return err
}

// errPooled refuses a DATABASE_URL no hold lasts on. open-bsp-whatsmeow says it in the same
// words.
var errPooled = errors.New("DATABASE_URL goes through a pooler in transaction mode, where no lock on the store holds, " +
	"so a second bridge could run beside this one: connect to Postgres directly, or through a pooler in session mode")

// ownsSession answers errPooled for a hold whose statements go each to whichever session of
// a pooler is free. It is asked before the lock is: one taken there stays with the pooler
// after the bridge ends, and the next start waits for it.
//
// Two connections open at once that have a session each never answer the same pid, and each
// always answers its own. A pooler that hands out the last session returned gives hold's to
// the other, and one that hands out the oldest gives hold another at its second question.
// The rounds are for a pooler that others use at the same moment.
func ownsSession(ctx context.Context, db *sql.DB, hold holding) error {
	other, err := openHolding(ctx, db)
	if err != nil {
		return err
	}
	defer other.conn.Close()
	own, err := hold.session(ctx)
	if err != nil {
		return err
	}
	for range 5 {
		again, err := hold.session(ctx)
		if err != nil {
			return err
		}
		others, err := other.session(ctx)
		if err != nil {
			return err
		}
		if again != own || others == own {
			return errPooled
		}
	}
	return nil
}

// watchHold asks every so often whether the store is held still, and returns why it is not,
// or nil once done. A process may be stopped as a whole, for longer than whoever takes the
// store after it waits: its machine paused, its container frozen. It has asked nothing
// meanwhile, and wakes with every client it had. So one that wakes most or later after the
// last time it asked and was told yes holds nothing, and does not ask: each second it did
// would be one of two clients on one key. Nor does an answer that comes as late count, and
// ask is told by when it is to have one.
func watchHold(done <-chan struct{}, every, most time.Duration, now func() time.Time, ask func(by time.Time) error) error {
	last := now()
	stoodStill := func(at time.Time) error {
		// By either clock: a paused machine's own may have stood still with it.
		if away := max(at.Sub(last), at.Round(0).Sub(last.Round(0))); away >= most {
			return fmt.Errorf("the process stood still for %s", away)
		}
		return nil
	}
	for {
		select {
		case <-done:
			return nil
		case <-time.After(every):
		}
		asked := now()
		if err := stoodStill(asked); err != nil {
			return err
		}
		if err := ask(last.Add(most)); err != nil {
			return err
		}
		if err := stoodStill(now()); err != nil {
			return err
		}
		last = asked
	}
}

// sessionTables are the tables whose rows end with their session, beside its row,
// its keys and its rule, which ends by a call of its own.
var sessionTables = []string{"bridge_chats", "bridge_sync", "bridge_sync_chats", "bridge_readbacks", "bridge_held", "bridge_peers",
	"bridge_chat_state", "bridge_messages", "bridge_reactions", "bridge_poll_votes", "bridge_profiles", "bridge_history_requests",
	"bridge_dispatches"}

// createTables makes the bridge's tables, the same on both engines but for how
// each spells bytes and an id drawn in order.
func (s *Store) createTables(ctx context.Context) error {
	identity, bytes := "integer primary key autoincrement", "blob"
	if s.dialect == "postgres" {
		identity, bytes = "bigint generated by default as identity primary key", "bytea"
	}
	for _, statement := range []string{
		// Each session's keys (session_storage.go): gotd's session as a whole,
		// sealed by the kind `sealer` names, or in the clear when it names none.
		`create table if not exists bridge_auth (
			session    text primary key,
			sealer     text not null default '',
			data       ` + bytes + ` not null,
			updated_at bigint not null
		)`,
		// The sessions the bridge holds (sessions.go), by `<address>@<owner>`, as
		// every table of theirs is; and those Telegram ended, with the word that said so
		// (ended.go).
		`create table if not exists bridge_sessions (
			session      text primary key,
			owner        text not null,
			address      text not null,
			agent_id     text not null default '',
			device       text not null default '',
			window_hours integer not null default 0,
			stopped      boolean not null default false,
			claimed      boolean not null default false,
			ended        text not null default ''
		)`,
		// The logins the bridge made that no session holds, and is to log out (unheld.go),
		// by their key's id: their keys, as bridge_auth has a session's, and until when, in
		// seconds, somebody may yet sign in with them.
		`create table if not exists bridge_unheld (
			device  text primary key,
			session text not null,
			sealer  text not null default '',
			data    ` + bytes + ` not null,
			lapses  bigint not null default 0
		)`,
		// Where the streams the bridge posts go (push.go), by session: a stream outlives
		// its session's row.
		`create table if not exists bridge_pushes (
			session text primary key,
			url     text not null
		)`,
		// Each session's items and the media they name, until its consumer takes
		// them (stream.go). An item's id is its place in the stream, and neither
		// engine hands an id out twice, so a cursor never passes an item unseen.
		`create table if not exists bridge_stream (
			id        ` + identity + `,
			session   text not null,
			kind      text not null,
			payload   text not null,
			queued_at bigint not null
		)`,
		`create index if not exists bridge_stream_session on bridge_stream (session, id)`,
		// The highest cursor each stream's reader was given: one above it is another
		// store's.
		`create table if not exists bridge_stream_read (
			session text primary key,
			handed  bigint not null
		)`,
		`create table if not exists bridge_stream_media (
			id        text primary key,
			session   text not null,
			item      bigint,
			mime_type text not null,
			name      text not null default '',
			size      bigint not null default 0,
			source    text not null,
			stored_at bigint not null
		)`,
		`create index if not exists bridge_stream_media_item on bridge_stream_media (session, item)`,
		// Each session's rule (filter.go): the revision its writer named, the rule
		// as JSON, and when it was written.
		`create table if not exists bridge_filters (
			session    text primary key,
			revision   text not null,
			rule       text not null,
			updated_at bigint not null
		)`,
		// The chats each session has seen (chats.go). It has no column for anything
		// said in a chat.
		`create table if not exists bridge_chats (
			session        text not null,
			chat           text not null,
			kind           text not null,
			name           text not null default '',
			members        integer not null default 0,
			last_activity  bigint not null default 0,
			newest         integer not null default 0,
			announced_at   bigint not null default 0,
			announced_name text not null default '',
			moved_from     text not null default '',
			primary key (session, chat)
		)`,
		// Where each session is in Telegram's updates (sync_state.go): the account's
		// sequence, and each -100 chat's by its bare id, with when it was last there.
		`create table if not exists bridge_sync (
			session text primary key,
			pts     integer not null,
			qts     integer not null,
			date    integer not null,
			seq     integer not null
		)`,
		`create table if not exists bridge_sync_chats (
			session text not null,
			channel bigint not null,
			pts     integer not null,
			at      bigint not null default 0,
			primary key (session, channel)
		)`,
		// The -100 chats Telegram would not catch a session up on, to be read back
		// from their history (catchup.go): from the message past after_message, or from
		// since_at when the bridge had seen none, through until_message. cuts counts how
		// often Telegram cut it since, and tries how often reading it failed.
		`create table if not exists bridge_readbacks (
			session text not null,
			chat    text not null,
			after_message integer not null default 0,
			since_at bigint not null default 0,
			until_message integer not null default 0,
			cuts integer not null default 1,
			tries integer not null default 0,
			primary key (session, chat)
		)`,
		// What came of a chat that cannot be judged yet, as Telegram sent it (held.go):
		// each row a run of its updates, with whom they name. It is what people wrote, in
		// the clear, and goes past the session's window as the stream's items do.
		`create table if not exists bridge_held (
			id      ` + identity + `,
			session text not null,
			chat    text not null,
			updates ` + bytes + ` not null,
			held_at bigint not null
		)`,
		`create index if not exists bridge_held_session on bridge_held (session, chat, id)`,
		// Whom and what each session has met (peers.go): what a call must know to
		// name them.
		`create table if not exists bridge_peers (
			session     text not null,
			peer        text not null,
			kind        text not null,
			access_hash bigint not null default 0,
			name        text not null default '',
			username    text not null default '',
			phone       text not null default '',
			saved       boolean not null default false,
			glimpse     boolean not null default false,
			via_chat    text not null default '',
			via_message integer not null default 0,
			primary key (session, peer)
		)`,
		`create index if not exists bridge_peers_handle on bridge_peers (session, lower(username))`,
		// What each session knows of a chat beside its messages (chatstate.go), as
		// JSON.
		`create table if not exists bridge_chat_state (
			session text not null,
			chat    text not null,
			state   text not null,
			primary key (session, chat)
		)`,
		// The messages each session admitted, by their numbers and with nothing of
		// what they said but a hash (index.go); shared is one numbered with the account's own,
		// in a direct chat or a basic group.
		`create table if not exists bridge_messages (
			session text not null,
			chat    text not null,
			id      integer not null,
			shared  boolean not null,
			at      bigint not null,
			medium  text not null default '',
			played  boolean not null default false,
			own     boolean not null default false,
			choices text not null default '',
			words   text not null default '',
			said    boolean not null,
			primary key (session, chat, id)
		)`,
		`create index if not exists bridge_messages_id on bridge_messages (session, id)`,
		`create index if not exists bridge_messages_medium on bridge_messages (session, medium)`,
		`create index if not exists bridge_messages_at on bridge_messages (at)`,
		// Who has what reaction on a message (reactions.go), as JSON, as are the dates each
		// was said with, below.
		`create table if not exists bridge_reactions (
			session text not null,
			chat    text not null,
			id      integer not null,
			who     text not null,
			at      bigint not null,
			primary key (session, chat, id)
		)`,
		`create index if not exists bridge_reactions_at on bridge_reactions (at)`,
		// Who voted for what on a poll whose voters are named (polls.go), as JSON.
		`create table if not exists bridge_poll_votes (
			session text not null,
			chat    text not null,
			id      integer not null,
			who     text not null,
			at      bigint not null,
			primary key (session, chat, id)
		)`,
		`create index if not exists bridge_poll_votes_at on bridge_poll_votes (at)`,
		// Whose profile each session read, when, and the picture they had (profiles.go).
		`create table if not exists bridge_profiles (
			session    text not null,
			person     text not null,
			read_at    bigint not null,
			picture_id text not null default '',
			primary key (session, person)
		)`,
		// The history requests running (historyrequest.go), one a chat: what each asks
		// for, the oldest message it read and how many it delivered.
		`create table if not exists bridge_history_requests (
			session        text not null,
			chat           text not null,
			id             text not null,
			since_at       bigint not null default 0,
			count          integer not null default 0,
			before_message integer not null default 0,
			messages       integer not null default 0,
			started_at     bigint not null,
			primary key (session, chat)
		)`,
		// Each keyed dispatch and its answer (dispatches.go): when it was last sent, when
		// it first was, and the message it was answered with; and each of no key, for that
		// message alone.
		`create table if not exists bridge_dispatches (
			session      text not null,
			idem_key     text not null,
			body_hash    text not null,
			state        text not null,
			status       integer not null default 0,
			content_type text not null default '',
			answer       text not null default '',
			at           bigint not null,
			first_at     bigint not null,
			sent_id      text not null default '',
			primary key (session, idem_key)
		)`,
		`create index if not exists bridge_dispatches_sent on bridge_dispatches (session, sent_id)`,
		`create index if not exists bridge_dispatches_at on bridge_dispatches (at)`,
	} {
		if _, err := s.DB.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("create the tables: %w: %s", err, statement)
		}
	}
	// What the tables have had since the first release, whose stores have them without it.
	for _, column := range []struct{ table, name, is string }{
		{"bridge_sessions", "paired_at", "bigint not null default 0"}, // when the session was made, 0 when nobody noted it
		{"bridge_sessions", "paired_as", "text not null default ''"},  // and its device then
		{"bridge_pushes", "items", fmt.Sprintf("integer not null default %d", STREAM_LIMIT)},
		{"bridge_history_requests", "pairing", "boolean not null default false"}, // whether the session's pairing asked for it
		{"bridge_reactions", "dates", "text not null default ''"},                // when each reaction was said to be made
	} {
		_, missing := s.DB.ExecContext(ctx, `select `+column.name+` from `+column.table+` where 1 = 0`)
		if missing == nil {
			continue
		}
		if _, err := s.DB.ExecContext(ctx, `alter table `+column.table+` add column `+column.name+` `+column.is); err != nil {
			return fmt.Errorf("add %s to %s: %w, after %w", column.name, column.table, err, missing)
		}
	}
	// The first release, gone back to for a while, pairs an account again and leaves both as
	// the pairing before had them. Nobody noted this one's.
	if err := s.write(ctx, func(tx *sql.Tx) error {
		for _, statement := range []string{
			fmt.Sprintf(`update bridge_pushes set items = %d where session in (select session from bridge_sessions where paired_as <> device)`, STREAM_LIMIT),
			`update bridge_sessions set paired_at = 0, paired_as = device where paired_as <> device`,
		} {
			if _, err := tx.ExecContext(ctx, statement); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return fmt.Errorf("tell the pairings the first release made: %w", err)
	}
	return nil
}
