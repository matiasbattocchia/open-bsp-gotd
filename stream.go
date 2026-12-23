package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Stream is how a session reaches its consumer, who accepts no connections and
// reads instead. Everything the bridge says of a session is kept here, in the
// order it happened: the batches, the media they name, the lifecycle words. The
// consumer reads it (POST /sessions/{session}/pull), saying with each read how
// far it got. What it got to is deleted then and only then, so delivery is at
// least once, and a restart of either side resumes where the consumer said it
// was. Lifecycle words share the batches' order, so `logged_out` comes after the
// last batch before it.
//
// What is never read is owed for the session's window and then dropped, with a
// gap in its place that says so.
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

func (s *Stream) wake(lane *streamLane) {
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

// uri is what the item's file part carries: a URL relative to the one the
// consumer pulls from, which resolves to GET /sessions/{session}/media/<id>.
func (m StreamMedium) uri() string {
	return "media/" + m.ID
}

// batchEntry is the item a batch becomes, stamped with its session.
func batchEntry(key sessionKey, batch WebhookBatch, media ...StreamMedium) (streamEntry, error) {
	batch.Session, batch.OrganizationAddress = key.String(), key.address
	payload, err := json.Marshal(batch)
	return streamEntry{kind: itemBatch, payload: payload, media: media}, err
}

// wordEntry is the item a lifecycle word becomes.
func wordEntry(word SessionEvent) (streamEntry, error) {
	payload, err := json.Marshal(word)
	return streamEntry{kind: itemEvent, payload: payload}, err
}

// Append adds entries to the stream of session, a session key, in their order,
// and wakes whoever waits on it. They are written in one transaction with their
// media and with whatever the callers' own writes add to it, so nothing the
// bridge remembers of an item is there without the item, or the other way round.
func (s *Stream) Append(ctx context.Context, session string, entries []streamEntry, with ...func(context.Context, *sql.Tx) error) error {
	lane := s.lane(session)
	lane.write.Lock()
	defer lane.write.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, entry := range entries {
		if err := s.insertEntry(ctx, tx, session, entry); err != nil {
			return err
		}
	}
	for _, write := range with {
		if err := write(ctx, tx); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	if len(entries) > 0 {
		s.wake(lane)
	}
	return nil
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

// Say keeps a lifecycle word in the stream, in its place among the batches.
func (s *Stream) Say(ctx context.Context, word SessionEvent, with ...func(context.Context, *sql.Tx) error) error {
	entry, err := wordEntry(word)
	if err != nil {
		return err
	}
	return s.Append(ctx, word.Session, []streamEntry{entry}, with...)
}

// StreamItem is one item as a read answers it: Body is the batch or the word,
// and Cursor acknowledges through it.
type StreamItem struct {
	Cursor string          `json:"cursor"`
	Type   string          `json:"type"`
	Body   json.RawMessage `json:"body"`
}

// streamCursor reads a cursor the stream handed out: an item's id, in decimal.
// The consumer holds it as an opaque string; empty is the start of the stream.
func streamCursor(raw string) (int64, error) {
	if raw == "" {
		return 0, nil
	}
	id, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || id < 0 {
		return 0, fmt.Errorf("%q is not a cursor this stream handed out", raw)
	}
	return id, nil
}

// Read acknowledges session's items through after, deleting them and their
// media, and answers the oldest that follow, at most limit. With none to answer
// it waits up to wait for one to land, and answers what came; nothing, once the
// wait is over or the reader is gone.
func (s *Stream) Read(ctx context.Context, session string, after int64, limit int, wait time.Duration) ([]StreamItem, error) {
	if err := s.acknowledge(ctx, session, after); err != nil {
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
		items, err := s.items(ctx, session, after, limit)
		if err != nil || len(items) > 0 || expired == nil {
			return items, err
		}
		select {
		case <-landed:
		case <-expired:
			return nil, nil
		case <-ctx.Done():
			return nil, nil
		}
	}
}

// acknowledge deletes session's items through after, and the media they named,
// in one transaction: an item that stays keeps its media.
func (s *Stream) acknowledge(ctx context.Context, session string, after int64) error {
	if after <= 0 {
		return nil
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, statement := range []string{
		`delete from bridge_stream_media where session = $1 and item <= $2`,
		`delete from bridge_stream where session = $1 and id <= $2`,
	} {
		if _, err := tx.ExecContext(ctx, statement, session, after); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Stream) items(ctx context.Context, session string, after int64, limit int) ([]StreamItem, error) {
	rows, err := s.db.QueryContext(ctx, `
		select id, kind, payload from bridge_stream
		where session = $1 and id > $2 order by id limit $3`,
		session, after, limit,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var items []StreamItem
	for rows.Next() {
		var (
			id      int64
			item    StreamItem
			payload string
		)
		if err := rows.Scan(&id, &item.Type, &payload); err != nil {
			return nil, err
		}
		item.Cursor = strconv.FormatInt(id, 10)
		item.Body = json.RawMessage(payload)
		items = append(items, item)
	}
	return items, rows.Err()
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
		select window_hours, agent_id from bridge_sessions where session = $1`, session).Scan(&hours, &terms.agentID)
	if errors.Is(err, sql.ErrNoRows) {
		return terms, nil
	}
	if err != nil {
		return owedTerms{}, err
	}
	terms.held = true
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
	lane := s.lane(session)
	lane.write.Lock()
	defer lane.write.Unlock()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// Every row is read before anything is written: a connection that streams a
	// result takes no other statement until it is done.
	rows, err := tx.QueryContext(ctx, `
		select id, kind, payload, queued_at from bridge_stream
		where session = $1 and queued_at < $2 order by id`, session, cutoff)
	if err != nil {
		return err
	}
	var (
		lost loss
		last int64
	)
	for rows.Next() {
		var (
			kind, payload string
			queuedAt      int64
		)
		if err := rows.Scan(&last, &kind, &payload, &queuedAt); err != nil {
			rows.Close()
			return err
		}
		lost.add(kind, []byte(payload), time.UnixMilli(queuedAt))
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	if last == 0 {
		return nil
	}

	if _, err := tx.ExecContext(ctx, `
		delete from bridge_stream where session = $1 and queued_at < $2 and id <= $3`,
		session, cutoff, last); err != nil {
		return err
	}
	if lost.reported(terms.held) {
		gap, err := wordEntry(keyWord(session, terms.agentID, "gap", lost.extra(gapWindow)))
		if err != nil {
			return err
		}
		if err := s.insertEntry(ctx, tx, session, gap); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	if lost.fresh > 0 {
		s.log.Error("items went unread past the window: dropped, and said with a gap",
			"session", session, "items", lost.fresh, "since", lost.from.UTC().Format(time.RFC3339))
	}
	s.wake(lane)
	return nil
}

// isMediumID is whether id is one the stream hands out: 16 lowercase hex digits.
func isMediumID(id string) bool {
	return len(id) == 16 && strings.Trim(id, "0123456789abcdef") == ""
}
