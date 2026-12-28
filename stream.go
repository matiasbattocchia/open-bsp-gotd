package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// Stream is what the bridge owes each session's consumer, in the order it happened: the
// batches, the media they name, the lifecycle words. A consumer that accepts no
// connections reads it (POST /sessions/{session}/pull), saying with each read how far it
// got; one that does is posted it (push.go), and says so with a 2xx. What it got to is
// deleted then and only then, so delivery is at least once, and a restart of either
// side resumes where the consumer said it was. Lifecycle words share the batches'
// order, so `logged_out` comes after the last batch before it.
//
// What is never taken is owed for the session's window and then dropped, with a gap in
// its place that says so.
//
// An item's id is its place in the stream: ids grow, and a consumer's cursor is
// the id it read through. A medium is a row of its own, named by the item that
// carries its uri, and goes when that item does; the row holds where the bytes
// are fetched from, never the bytes (media.go).
type Stream struct {
	db  *sql.DB
	log *slog.Logger
	// The clock items are queued by.
	now func() time.Time
	// The window of a session that asks none, and of a stream no session feeds.
	window time.Duration
	// Closed when the process stops: whoever waits for an item waits no more.
	ending <-chan struct{}

	mu    sync.Mutex
	lanes map[string]*streamLane // by session key
}

// streamLane is what one session's stream needs in memory.
type streamLane struct {
	// One write at a time. An item's id is drawn as it is written, and on
	// Postgres two writes at once could commit out of id order: a consumer whose
	// cursor passed the later one would never see the earlier.
	write sync.Mutex
	// Closed when an item lands, and replaced: whoever waits on it wakes.
	landed chan struct{}
	// The last cursor refused, so that it is logged once.
	refused atomic.Int64
}

// What an item is: a batch of traffic or a lifecycle word.
const (
	itemBatch = "batch"
	itemEvent = "event"
)

// STREAM_WAIT is the longest a read waits for an item when there is none: short
// enough for every proxy in front of the bridge to keep the request open.
// STREAM_LIMIT is how many items a read answers unless it asks for fewer or
// more, and STREAM_LIMIT_MAX the most it may ask for.
const (
	STREAM_WAIT      = 30 * time.Second
	STREAM_LIMIT     = 20
	STREAM_LIMIT_MAX = 100
)

// streamLimit is the most items an answer carries for the limit asked, 0 for none.
func streamLimit(asked int) int {
	if asked <= 0 {
		return STREAM_LIMIT
	}
	return min(asked, STREAM_LIMIT_MAX)
}

// STREAM_BYTES is what an answer's items add up to at most, which with what goes
// around them is under the 16 MB a consumer takes: one that refused a post for its size
// would be posted the same again until the window ends. An item larger than that by
// itself is answered alone; none is (BATCH_BYTES).
var STREAM_BYTES = 15 << 20

// STREAM_SWEEP is how often items past their session's window are looked for.
const STREAM_SWEEP = time.Minute

func NewStream(db *sql.DB, window time.Duration, now func() time.Time, log *slog.Logger) *Stream {
	return &Stream{db: db, log: log, now: now, window: window, lanes: make(map[string]*streamLane)}
}

// Start drops what a previous process left past its window, and keeps doing so
// until ctx ends.
func (s *Stream) Start(ctx context.Context) {
	s.sweep(ctx)
	go func() {
		ticker := time.NewTicker(STREAM_SWEEP)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				s.sweep(ctx)
			}
		}
	}()
}

func (s *Stream) lane(session string) *streamLane {
	s.mu.Lock()
	defer s.mu.Unlock()
	lane, ok := s.lanes[session]
	if !ok {
		lane = &streamLane{landed: make(chan struct{})}
		s.lanes[session] = lane
	}
	return lane
}

// landed is what a reader of session's stream waits on: closed by the next item.
// A reader takes it before it looks, so an item landing between the look and the
// wait still wakes it.
func (s *Stream) landed(session string) <-chan struct{} {
	lane := s.lane(session)
	s.mu.Lock()
	defer s.mu.Unlock()
	return lane.landed
}

func (s *Stream) wake(session string) {
	lane := s.lane(session)
	s.mu.Lock()
	defer s.mu.Unlock()
	close(lane.landed)
	lane.landed = make(chan struct{})
}

// streamEntry is an item to be written, with the media it names.
type streamEntry struct {
	kind    string
	payload []byte
	media   []StreamMedium
}

// StreamMedium is a medium an item names: what it is, and where its bytes are
// fetched from (media.go), which the item itself never says.
type StreamMedium struct {
	ID       string
	MimeType string
	Name     string
	Size     int64
	Source   mediumSource
}

// mediumPrefix begins a medium's uri.
const mediumPrefix = "media/"

// uri is what the item's file part carries: a URL relative to the session's pull
// address, which resolves to GET /sessions/{session}/media/<id>.
func (m StreamMedium) uri() string {
	return mediumPrefix + m.ID
}

// batchEntry is the item a batch becomes, stamped with its session.
func batchEntry(key sessionKey, batch WebhookBatch, media ...StreamMedium) (streamEntry, error) {
	batch.Session, batch.OrganizationAddress = key.String(), key.address
	payload, err := json.Marshal(batch)
	return streamEntry{kind: itemBatch, payload: payload, media: media}, err
}

// wordEntry is the item a lifecycle word becomes, said now.
func (s *Stream) wordEntry(word SessionEvent) (streamEntry, error) {
	word.ID, word.Timestamp = randomID(), stamp(s.now())
	payload, err := json.Marshal(word)
	return streamEntry{kind: itemEvent, payload: payload}, err
}

type storeWrite = func(context.Context, *sql.Tx) error

// Append keeps what session says until its consumer has it, in its place behind what it
// said before, and returns once it is durable. It is one write with the media the
// entries name and whatever the caller's own writes add, so nothing the bridge remembers
// of an item is there without the item, or the other way round.
func (s *Stream) Append(ctx context.Context, session *Session, entries []streamEntry, with ...storeWrite) error {
	key := session.key().String()
	if err := s.write(ctx, key, func(ctx context.Context, tx *sql.Tx) error {
		for _, entry := range entries {
			if err := s.insertEntry(ctx, tx, key, entry); err != nil {
				return err
			}
		}
		for _, write := range with {
			if err := write(ctx, tx); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if len(entries) > 0 {
		s.wake(key)
	}
	return nil
}

// Say keeps a lifecycle word, in its place among the session's batches. A session that was
// deleted, or whose account was paired again, has none to say: its consumer would take it
// for the new one's. It is errSessionGone, and nothing is kept.
func (s *Stream) Say(ctx context.Context, session *Session, word SessionEvent, with ...storeWrite) error {
	entry, err := s.wordEntry(word)
	if err != nil {
		return err
	}
	// Asked last, since the word of a pairing is written with the row that makes it the session.
	return s.Append(ctx, session, []streamEntry{entry}, slices.Concat(with, []storeWrite{func(ctx context.Context, tx *sql.Tx) error {
		var its int
		err := tx.QueryRowContext(ctx, `
			select count(*) from bridge_sessions where session = $1 and device = $2`, session.key().String(), session.Device).Scan(&its)
		if err == nil && its == 0 {
			err = errSessionGone
		}
		return err
	}})...)
}

// write runs do in a transaction, committed unless it fails, while nothing else is
// written of what session, a session key, is owed: so items take their places one write
// after another, on an engine that runs several at once too.
func (s *Stream) write(ctx context.Context, session string, do storeWrite) error {
	lane := s.lane(session)
	lane.write.Lock()
	defer lane.write.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := do(ctx, tx); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Stream) insertEntry(ctx context.Context, tx *sql.Tx, session string, entry streamEntry) error {
	var id int64
	if err := tx.QueryRowContext(ctx, `
		insert into bridge_stream (session, kind, payload, queued_at)
		values ($1, $2, $3, $4) returning id`,
		session, entry.kind, string(entry.payload), s.now().UnixMilli(),
	).Scan(&id); err != nil {
		return err
	}
	for _, medium := range entry.media {
		if err := s.insertMedium(ctx, tx, session, &id, medium); err != nil {
			return err
		}
	}
	return nil
}

func (s *Stream) insertMedium(ctx context.Context, db execer, session string, item *int64, medium StreamMedium) error {
	source, err := json.Marshal(medium.Source)
	if err != nil {
		return err
	}
	_, err = db.ExecContext(ctx, `
		insert into bridge_stream_media (id, session, item, mime_type, name, size, source, stored_at)
		values ($1, $2, $3, $4, $5, $6, $7, $8)`,
		medium.ID, session, item, medium.MimeType, medium.Name, medium.Size, string(source), s.now().UnixMilli())
	return err
}

type execer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// KeepMedia keeps media no item names, a history page's: its answer names them,
// and they are there for the session's window.
func (s *Stream) KeepMedia(ctx context.Context, session string, media []StreamMedium) error {
	if len(media) == 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, medium := range media {
		if err := s.insertMedium(ctx, tx, session, nil, medium); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// StreamItem is one item as a read answers it: Body is the batch or the word,
// and Cursor acknowledges through it.
type StreamItem struct {
	Cursor string          `json:"cursor"`
	Type   string          `json:"type"`
	Body   json.RawMessage `json:"body"`
}

// streamCursor reads a cursor: an item's id, in decimal. The consumer holds it as
// an opaque string; empty is the start of the stream.
func streamCursor(raw string) (int64, error) {
	if raw == "" {
		return 0, nil
	}
	id, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || id < 0 {
		return 0, fmt.Errorf("%q is not a cursor", raw)
	}
	return id, nil
}

// Read acknowledges session's items through after, deleting them and their
// media, and answers the oldest that follow, at most limit. With none to answer
// it waits up to wait for one to land, and answers what came; nothing, once the
// wait is over or done is. A cursor the stream never handed out acknowledges
// nothing, and the read starts at the oldest item still owed: its answer carries
// the cursors to go on from. done ends the wait and nothing else: what the reader got
// through is acknowledged even when it is gone by now.
func (s *Stream) Read(done context.Context, session string, after int64, limit int, wait time.Duration) ([]StreamItem, error) {
	ctx := context.WithoutCancel(done)
	after, err := s.acknowledge(ctx, session, after)
	if err != nil {
		return nil, err
	}

	var expired <-chan time.Time
	if wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		expired = timer.C
	}
	for {
		landed := s.landed(session)
		items, last, err := s.items(ctx, session, after, limit)
		if err == nil && len(items) > 0 {
			err = s.handOut(ctx, session, last)
		}
		if err != nil || len(items) > 0 || expired == nil {
			return items, err
		}
		select {
		case <-landed:
		case <-expired:
			return nil, nil
		case <-s.ending:
			return nil, nil
		case <-done.Done():
			return nil, nil
		}
	}
}

// handOut keeps last as the highest cursor session's reader was given, before it is
// given it.
func (s *Stream) handOut(ctx context.Context, session string, last int64) error {
	_, err := s.db.ExecContext(ctx, `
		insert into bridge_stream_read (session, handed) values ($1, $2)
		on conflict (session) do update set handed = excluded.handed
		where bridge_stream_read.handed < excluded.handed`, session, last)
	if err != nil {
		return fmt.Errorf("keep the cursor handed out: %w", err)
	}
	return nil
}

// acknowledge deletes session's items through after, and the media they named,
// in one transaction: an item that stays keeps its media. It answers where the read
// starts: after, or the start of the stream for a cursor above the highest handed out.
// Such a cursor is another store's (the session was moved here, or this store was put
// back to an earlier day, or begun again), and what is owed below it was never read.
func (s *Stream) acknowledge(ctx context.Context, session string, after int64) (from int64, err error) {
	if after <= 0 {
		return 0, nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	var highest int64
	err = tx.QueryRowContext(ctx, `select handed from bridge_stream_read where session = $1`, session).Scan(&highest)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return 0, fmt.Errorf("read the highest cursor handed out: %w", err)
	}
	if after > highest {
		if s.lane(session).refused.Swap(after) != after { // said once, not at every read
			s.log.Warn("a cursor is above any the session's stream handed out: it acknowledges nothing, and the read starts at the oldest item owed",
				"session", session, "after", after, "highest", highest)
		}
		return 0, nil
	}
	for _, statement := range []string{
		`delete from bridge_stream_media where session = $1 and item <= $2`,
		`delete from bridge_stream where session = $1 and id <= $2`,
	} {
		if _, err := tx.ExecContext(ctx, statement, session, after); err != nil {
			return 0, err
		}
	}
	return after, tx.Commit()
}

// items reads session's oldest items after a cursor, at most limit and STREAM_BYTES of
// them, and the id of the last.
func (s *Stream) items(ctx context.Context, session string, after int64, limit int) (items []StreamItem, last int64, err error) {
	rows, err := s.db.QueryContext(ctx, `
		select id, kind, payload from bridge_stream
		where session = $1 and id > $2 order by id limit $3`,
		session, after, limit,
	)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	size := 0
	for rows.Next() {
		var (
			id      int64
			item    StreamItem
			payload string
		)
		if err := rows.Scan(&id, &item.Type, &payload); err != nil {
			return nil, 0, err
		}
		if size += len(payload); size > STREAM_BYTES && len(items) > 0 {
			return items, last, nil
		}
		item.Cursor, last = strconv.FormatInt(id, 10), id
		item.Body = json.RawMessage(payload)
		items = append(items, item)
	}
	return items, last, rows.Err()
}

// Holds answers whether session's stream still has anything to read.
func (s *Stream) Holds(ctx context.Context, session string) (bool, error) {
	var one int
	err := s.db.QueryRowContext(ctx, `
		select 1 from bridge_stream where session = $1 limit 1`, session).Scan(&one)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil, err
}

// Behind answers whether session's consumer has more than most items to read, or a gap: it
// is away, for so long that items were dropped, and what is added now would be dropped too.
func (s *Stream) Behind(ctx context.Context, session string, most int) (bool, error) {
	rows, err := s.db.QueryContext(ctx, `
		select case when kind = $2 then payload else '' end from bridge_stream
		where session = $1 order by id limit $3`, session, itemEvent, most+1)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	owed := 0
	for rows.Next() {
		var (
			payload string
			word    SessionEvent
		)
		if err := rows.Scan(&payload); err != nil {
			return false, err
		}
		if json.Unmarshal([]byte(payload), &word) == nil && word.Event == "gap" {
			return true, nil
		}
		owed++
	}
	return owed > most, rows.Err()
}

// Medium is the medium kept under id for session, or nil once it is gone: its
// item read, or dropped past the window.
func (s *Stream) Medium(ctx context.Context, session, id string) (*StreamMedium, error) {
	var source string
	medium := StreamMedium{ID: id}
	err := s.db.QueryRowContext(ctx, `
		select mime_type, name, size, source from bridge_stream_media
		where id = $1 and session = $2`,
		id, session,
	).Scan(&medium.MimeType, &medium.Name, &medium.Size, &source)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if err := json.Unmarshal([]byte(source), &medium.Source); err != nil {
		return nil, fmt.Errorf("medium %s of %s: %w", id, session, err)
	}
	return &medium, nil
}

// SetMediumSource keeps where a medium is now fetched from, once Telegram gave
// its file a new reference.
func (s *Stream) SetMediumSource(ctx context.Context, session, id string, source mediumSource) error {
	raw, err := json.Marshal(source)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `
		update bridge_stream_media set source = $1 where id = $2 and session = $3`, string(raw), id, session)
	return err
}

// owedTerms is how a session's owed items are kept: how long they are owed, the
// agent its words name, and whether the bridge still holds the session.
type owedTerms struct {
	window  time.Duration
	agentID string
	held    bool
}

// terms reads a session's owedTerms off its row, not off the session in memory:
// what the stream holds outlives the session, and is swept before a start
// registers it again. A key no row names any more is owed for the bridge's
// window.
func (s *Stream) terms(ctx context.Context, session string) (owedTerms, error) {
	var hours int
	terms := owedTerms{window: s.window}
	err := s.db.QueryRowContext(ctx, `
		select window_hours, agent_id, ended = '' from bridge_sessions where session = $1`, session,
	).Scan(&hours, &terms.agentID, &terms.held)
	if errors.Is(err, sql.ErrNoRows) {
		return terms, nil
	}
	if err != nil {
		return owedTerms{}, err
	}
	if hours > 0 {
		terms.window = time.Duration(hours) * time.Hour
	}
	return terms, nil
}

// sweep drops every item owed past its session's window, and says so in that
// session's stream with a gap; then every medium no item holds any more: one
// whose item went, or a page's past the window.
func (s *Stream) sweep(ctx context.Context) {
	sessions, err := s.streams(ctx)
	if err != nil {
		if ctx.Err() == nil {
			s.log.Error("looking for stream items past their window", "error", err)
		}
		return
	}
	for _, session := range sessions {
		terms, err := s.terms(ctx, session)
		if err != nil {
			s.log.Error("reading a session's window", "session", session, "error", err)
			continue
		}
		cutoff := s.now().Add(-terms.window).UnixMilli()
		if err := s.expire(ctx, session, terms, cutoff); err != nil {
			s.log.Error("dropping stream items past their window", "session", session, "error", err)
		}
		if _, err := s.db.ExecContext(ctx, `
			delete from bridge_stream_media where session = $1 and item is null and stored_at < $2`,
			session, cutoff); err != nil {
			s.log.Error("dropping a page's media past the window", "session", session, "error", err)
		}
	}
	if _, err := s.db.ExecContext(ctx, `
		delete from bridge_stream_media
		where item is not null and not exists (
		      select 1 from bridge_stream where bridge_stream.id = bridge_stream_media.item)`); err != nil {
		s.log.Error("dropping media no item holds", "error", err)
	}
	if _, err := s.db.ExecContext(ctx, `
		delete from bridge_stream_read
		where not exists (select 1 from bridge_stream where bridge_stream.session = bridge_stream_read.session)
		  and not exists (select 1 from bridge_sessions where bridge_sessions.session = bridge_stream_read.session)`); err != nil {
		s.log.Error("dropping how far the streams of sessions that are gone were read", "error", err)
	}
}

// streams are the sessions the store keeps anything to read for.
func (s *Stream) streams(ctx context.Context) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `
		select session from bridge_stream union select session from bridge_stream_media`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var sessions []string
	for rows.Next() {
		var session string
		if err := rows.Scan(&session); err != nil {
			return nil, err
		}
		sessions = append(sessions, session)
	}
	return sessions, rows.Err()
}

// expire drops session's items queued before cutoff and appends the gap that
// says so, in one transaction: a drop is never silent, and a gap never names
// items that are still there. It holds the session's write, so the gap takes
// its place after every item written before it.
func (s *Stream) expire(ctx context.Context, session string, terms owedTerms, cutoff int64) error {
	var (
		lost loss
		last int64
	)
	if err := s.write(ctx, session, func(ctx context.Context, tx *sql.Tx) error {
		// Every row is read before anything is written: a connection that streams a
		// result takes no other statement until it is done.
		rows, err := tx.QueryContext(ctx, `
			select id, kind, payload, queued_at from bridge_stream
			where session = $1 and queued_at < $2 order by id`, session, cutoff)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var (
				kind, payload string
				queuedAt      int64
			)
			if err := rows.Scan(&last, &kind, &payload, &queuedAt); err != nil {
				return err
			}
			lost.add(kind, []byte(payload), time.UnixMilli(queuedAt))
		}
		if err := rows.Err(); err != nil || last == 0 {
			return err
		}
		rows.Close()

		if _, err := tx.ExecContext(ctx, `
			delete from bridge_stream where session = $1 and queued_at < $2 and id <= $3`,
			session, cutoff, last); err != nil {
			return err
		}
		if !lost.reported(terms.held) {
			return nil
		}
		gap, err := s.wordEntry(keyWord(session, terms.agentID, "gap", lost.extra(gapWindow)))
		if err != nil {
			return err
		}
		return s.insertEntry(ctx, tx, session, gap)
	}); err != nil || last == 0 {
		return err
	}
	if lost.fresh > 0 {
		s.log.Error("items nobody took within the window: dropped, and said with a gap",
			"session", session, "items", lost.fresh, "since", lost.from.UTC().Format(time.RFC3339))
	}
	s.wake(session)
	return nil
}
