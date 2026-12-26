package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math"
	"net/http"
	"sync"
	"time"
)

// Outbox is how everything a session says reaches its consumer. A pull session's
// items go to its stream, where its consumer reads them. A push session's are written
// to bridge_outbox, in the same write as what the bridge remembers of them, and posted
// to its receiver by a lane of the session's own: oldest first, each row deleted once
// the receiver took it, and posted again on DELIVERY_BACKOFF until it does. The rows live
// in the store, so a restart resumes where the last process stopped.
//
// Nothing is let go in silence. A row is owed for its session's window, and past it goes
// with a gap; one whose content the receiver refuses goes at once, with a gap of its own
// cause. Anything else a receiver answers, a token it does not know or a path it does not
// have yet included, says nothing of the row, which is tried again.
//
// A lane posts its oldest row that is due, a row tried before taking turns with one that
// never was (due). A batch that failed waits out its own backoff while the rows behind it
// go on, so one the receiver cannot take yet holds up nothing; a receiver that takes none
// is left alone as a whole (answers). Arrival order is not a
// batch's to keep: each carries its own timestamps, and a receiver keeps a change that
// comes before its message. It files by external_id, so a batch posted twice, after a
// timeout the receiver went on to finish, is one batch.
//
// A word is the session's state from when it is heard, with no time of its own, so
// words keep their order: one that waits holds back the words behind it, and the last
// the receiver hears is the last that happened. A pairing's `connected` holds back
// every row behind it: it is what makes the account the receiver's, which may refuse the
// batches of one it does not know. A receiver that answers, and will have none of a word,
// may have no place for words at all: past WORD_PATIENCE its words are tried on, and hold
// back nothing. A history request's history_done comes after the request's batches, and
// orders nothing else.
type Outbox struct {
	stream  *Stream
	openbsp *OpenBSP
	db      *sql.DB
	log     *slog.Logger
	now     func() time.Time
	// Opens a medium in Telegram, from a byte that begins a part, its first bytes read.
	open func(ctx context.Context, session string, medium StreamMedium, from int64) (io.Reader, error)

	mu     sync.Mutex
	lanes  map[string]chan struct{} // by session key: a lane's wake
	busy   map[string]time.Time     // by receiver: until when it is left alone
	missed map[string]*outage       // by receiver: what it failed to take since it last took anything
	closed bool

	// Closed by Close: every lane returns once nothing is due. life ends a post under
	// way, and running counts the lanes still going.
	closing chan struct{}
	life    context.Context
	cut     context.CancelFunc
	running sync.WaitGroup
}

// DELIVERY_BACKOFF is the wait before post number N+1 of a row, by posts already
// failed; the last rung repeats. A retry that ever succeeds mostly does within minutes,
// so the ladder climbs fast and then stays at a minute, which is all an outage costs
// past its recovery.
var DELIVERY_BACKOFF = []time.Duration{
	1 * time.Second,
	2 * time.Second,
	4 * time.Second,
	8 * time.Second,
	16 * time.Second,
	32 * time.Second,
	1 * time.Minute,
}

var (
	// FILE_RETRY is the wait before each further try at a file Telegram fails to hand
	// over, link up and no flood: past the last, its message goes without it. The last ones
	// are long, so that a data center's bad half hour costs nobody a file. A file out of
	// reach, or one the receiver cannot take yet, is waited for as the message is owed.
	FILE_RETRY = []time.Duration{5 * time.Second, time.Minute, 5 * time.Minute, 15 * time.Minute}
	// WORD_PATIENCE is how long a word its receiver refuses (disowned) holds back what is
	// behind it. One nobody could read, the receiver away or broken, holds it as long as
	// it waits: what is behind would fare no better.
	WORD_PATIENCE = 5 * time.Minute
	// RECEIVER_TRIES is how many different rows a receiver may fail to take, with none it
	// took between them, before it is taken for away, whatever they said, and left alone on
	// DELIVERY_BACKOFF (answers).
	RECEIVER_TRIES = 5
	// LAST_POSTS is how long a bridge that stops goes on posting what is due, the word
	// that says so among it.
	LAST_POSTS = 5 * time.Second
)

func NewOutbox(stream *Stream, openbsp *OpenBSP, log *slog.Logger) *Outbox {
	life, cut := context.WithCancel(context.Background())
	return &Outbox{
		stream: stream, openbsp: openbsp, db: stream.db, log: log, now: stream.now,
		lanes: make(map[string]chan struct{}), busy: make(map[string]time.Time), missed: make(map[string]*outage),
		closing: make(chan struct{}), life: life, cut: cut,
	}
}

// Start resumes the lane of every session a previous process left rows of.
func (o *Outbox) Start(ctx context.Context) error {
	rows, err := o.db.QueryContext(ctx, `select distinct session from bridge_outbox`)
	if err != nil {
		return err
	}
	defer rows.Close()
	var sessions []string
	for rows.Next() {
		var session string
		if err := rows.Scan(&session); err != nil {
			return err
		}
		sessions = append(sessions, session)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for _, session := range sessions {
		o.wake(session)
	}
	return nil
}

// Close has every lane post what is due, for LAST_POSTS at most, and returns once each
// has stopped. What is still owed stays for the next Start, as does what is written
// after it.
func (o *Outbox) Close() {
	o.mu.Lock()
	if !o.closed {
		o.closed = true
		close(o.closing)
	}
	o.mu.Unlock()
	last := time.AfterFunc(LAST_POSTS, o.cut)
	defer last.Stop()
	o.running.Wait()
	o.cut()
}

// owed is what a session says, to its own consumer.
type owed struct {
	session *Session
	entries []streamEntry
}

type storeWrite = func(context.Context, *sql.Tx) error

// Append keeps what session says until its consumer has it, in its place behind what it
// said before, and returns once it is durable. It is one write with the media the
// entries name and whatever the caller's own writes add, so nothing the bridge remembers
// of an item is there without the item, or the other way round.
func (o *Outbox) Append(ctx context.Context, session *Session, entries []streamEntry, with ...storeWrite) error {
	return o.keep(ctx, session.key().String(), []owed{{session, entries}}, with...)
}

// Say keeps a lifecycle word, in its place among the session's batches.
func (o *Outbox) Say(ctx context.Context, session *Session, word SessionEvent, with ...storeWrite) error {
	entry, err := o.stream.wordEntry(word)
	if err != nil {
		return err
	}
	return o.Append(ctx, session, []streamEntry{entry}, with...)
}

// keep is Append for sessions that share key: one, and the one its owner's new pairing
// took the place of, whose consumer may be another.
func (o *Outbox) keep(ctx context.Context, key string, says []owed, with ...storeWrite) error {
	if err := o.stream.write(ctx, key, func(ctx context.Context, tx *sql.Tx) error {
		for _, one := range says {
			for _, entry := range one.entries {
				var err error
				if one.session.pulls() {
					err = o.stream.insertEntry(ctx, tx, key, entry)
				} else {
					err = o.insertOwed(ctx, tx, key, one.session.WebhookURL, entry)
				}
				if err != nil {
					return err
				}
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
	for _, one := range says {
		switch {
		case len(one.entries) == 0:
		case one.session.pulls():
			o.stream.wake(key)
		default:
			o.wake(key)
		}
	}
	return nil
}

// insertOwed writes a row owed to the receiver at webhookURL, and its media as the
// row's.
func (o *Outbox) insertOwed(ctx context.Context, tx *sql.Tx, session, webhookURL string, entry streamEntry) error {
	var id int64
	if err := tx.QueryRowContext(ctx, `
		insert into bridge_outbox (session, webhook_url, kind, payload, request, queued_at)
		values ($1, $2, $3, $4, $5, $6) returning id`,
		session, webhookURL, entry.kind, string(entry.payload), entry.request, o.now().UnixMilli(),
	).Scan(&id); err != nil {
		return err
	}
	for _, medium := range entry.media {
		source, err := json.Marshal(medium.Source)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			insert into bridge_outbox_media (id, item, folder, mime_type, name, size, source)
			values ($1, $2, $3, $4, $5, $6, $7)`,
			medium.ID, id, medium.folder(), medium.MimeType, medium.Name, medium.Size, string(source)); err != nil {
			return err
		}
	}
	return nil
}

// wake tells session's lane there is a row, starting the lane if it has none. The
// signal is a one-slot buffer: a lane busy posting finds it on its next look, and any
// number of wakes meanwhile are the one look. A closed outbox starts none.
func (o *Outbox) wake(session string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		return
	}
	woken, ok := o.lanes[session]
	if !ok {
		woken = make(chan struct{}, 1)
		o.lanes[session] = woken
		o.running.Go(func() { o.drain(session, woken) })
	}
	select {
	case woken <- struct{}{}:
	default:
	}
}

type outboxRow struct {
	id         int64
	webhookURL string
	kind       string
	payload    []byte
	queuedAt   time.Time
}

// path is where the row is posted under its receiver.
func (r *outboxRow) path() string {
	if r.kind == itemEvent {
		return sessionEventsPath
	}
	return webhookPath
}

// retry is what a lane knows of a row it could not post yet. It lives in the lane: a
// restart posts every owed row again at once, which a receiver that files by id takes.
type retry struct {
	failed int
	next   time.Time
	// How many times Telegram failed to hand over a file of its own, and which: a row may
	// have several, handed over in turn.
	faults int
	file   string
	// Since when, for a word, its receiver has refused it, and every other it was sent.
	refusedSince time.Time
}

// lane is what a session's own goroutine knows of what it owes.
type lane struct {
	session string
	retries map[int64]*retry
	// By webhook_url: since when it has refused every word it was sent. A word that comes
	// after is not waited for all over again.
	refusing map[string]time.Time
	// The last row posted was one never tried before.
	fresh bool
}

// heard notes what a receiver answered a word, for how long it is let hold back what is
// behind it.
func (l *lane) heard(row *outboxRow, r *retry, cause error) {
	switch {
	case row.kind != itemEvent:
	case !disowned(cause): // taken, or nobody read it
		delete(l.refusing, row.webhookURL)
		r.refusedSince = time.Time{}
	default:
		if l.refusing[row.webhookURL].IsZero() {
			l.refusing[row.webhookURL] = time.Now()
		}
		if r.refusedSince.IsZero() {
			r.refusedSince = l.refusing[row.webhookURL]
		}
	}
}

// outage is what a receiver failed to take since it last took anything: which rows, up to
// RECEIVER_TRIES of them, and how often it was asked since they were that many.
type outage struct {
	rows  map[int64]bool
	asked int
}

// answers notes what came of a row's post to a receiver: how long it asks to be left
// alone, or that it is away. Each row waits out its own backoff, so a receiver that is
// down would be asked once for each of the thousands it is owed; once it took none of
// RECEIVER_TRIES of them, it is posted one at a time, however many it is owed and by
// whichever lane, until it takes one. Fewer rows than that say nothing of the receiver,
// however often it fails at them: the next is posted at once.
func (o *Outbox) answers(receiver string, row int64, cause error) {
	var (
		lost   *mediumError
		answer *ResponseError
		wait   time.Duration
	)
	if errors.As(cause, &answer) {
		wait = answer.RetryAfter
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	switch verdict := deliveryVerdict(cause); {
	case errors.As(cause, &lost) && lost.unread: // Telegram's fault, and the receiver was asked nothing
	case verdict != unreachable:
		delete(o.missed, receiver)
	default:
		missed := o.missed[receiver]
		if missed == nil {
			missed = &outage{rows: make(map[int64]bool)}
			o.missed[receiver] = missed
		}
		if len(missed.rows) < RECEIVER_TRIES {
			missed.rows[row] = true
		}
		if len(missed.rows) >= RECEIVER_TRIES {
			wait = max(wait, deliveryWait(missed.asked))
			missed.asked++
		}
	}
	if until := time.Now().Add(wait); wait > 0 && until.After(o.busy[receiver]) {
		o.busy[receiver] = until
	}
}

// left answers the receivers to leave alone, and until when.
func (o *Outbox) left(now time.Time) map[string]time.Time {
	o.mu.Lock()
	defer o.mu.Unlock()
	maps.DeleteFunc(o.busy, func(_ string, until time.Time) bool { return !until.After(now) })
	return maps.Clone(o.busy)
}

// What a row waiting for its next try holds back of the rows behind it, at the same
// receiver: nothing for a batch, the words for a word, every row for a pairing's
// `connected` (Outbox).
type holds int

const (
	holdsNothing holds = iota
	holdsWords
	holdsAll
)

// holdsOf reads what a row holds back while it waits; word is its payload, of a word
// alone.
func holdsOf(kind, word string) holds {
	if kind != itemEvent {
		return holdsNothing
	}
	var said SessionEvent
	if json.Unmarshal([]byte(word), &said) == nil && said.Event == wordConnected && said.Extra["device"] != nil {
		return holdsAll
	}
	return holdsWords
}

// due is the lane's next row, among those that neither wait for their next try nor are
// held back by one ahead of them, or nil with how long until the soonest try is (negative
// when the lane owes nothing). The oldest never tried and the one whose try has been due
// longest take turns: a few rows whose tries take longer than the wait between them, at a
// receiver that hangs on what they say, would otherwise be all it ever posts.
func (o *Outbox) due(l *lane) (*outboxRow, time.Duration, error) {
	now, retries := time.Now(), l.retries
	busy := o.left(now)
	most := math.MaxInt32
	if len(retries)+len(busy) == 0 {
		most = 1 // nothing waits, so the oldest is due: a backlog is not read whole for each of its rows
	}
	rows, err := o.db.QueryContext(o.life, `
		select id, webhook_url, kind, request, case when kind = $2 then payload else '' end
		from bridge_outbox where session = $1 order by id limit $3`, l.session, itemEvent, most)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	owes := make(map[int64]bool, len(retries))
	held := make(map[string]holds)    // by receiver
	requests := make(map[string]bool) // history requests with a batch that waits
	again, since := int64(-1), now    // the row tried before, and since when it is due
	pick, soonest := int64(-1), time.Duration(-1)
	waits := func(until time.Time) {
		if wait := until.Sub(now); soonest < 0 || wait < soonest {
			soonest = wait
		}
	}
	for pick < 0 && rows.Next() {
		var (
			id                            int64
			receiver, kind, request, word string
		)
		if err := rows.Scan(&id, &receiver, &kind, &request, &word); err != nil {
			return nil, 0, err
		}
		owes[id] = true
		done := kind == itemEvent && request != "" // a history_done, which its request's batches alone hold back
		if held[receiver] == holdsAll || (held[receiver] == holdsWords && kind == itemEvent && !done) || (done && requests[request]) {
			continue // its turn comes with the row's that holds it back
		}
		until, r := busy[o.openbsp.at(receiver).Base()], retries[id]
		if r != nil && r.next.After(until) {
			until = r.next
		}
		switch due := !until.After(now); {
		case due && r == nil:
			pick = id
			continue
		case due && (again < 0 || r.next.Before(since)):
			again, since = id, r.next
		case !due:
			waits(until)
		}
		switch {
		case kind == itemBatch && request != "":
			requests[request] = true
		case r != nil && !r.refusedSince.IsZero() && now.Sub(r.refusedSince) >= WORD_PATIENCE:
		case !done:
			held[receiver] = max(held[receiver], holdsOf(kind, word))
		}
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	rows.Close() // before the store is asked anything else
	if again >= 0 && (pick < 0 || l.fresh) {
		pick, l.fresh = again, false
	} else if pick >= 0 {
		l.fresh = true
	}
	if pick < 0 {
		for id := range retries {
			if !owes[id] {
				delete(retries, id)
			}
		}
		return nil, soonest, nil
	}

	var (
		row      = outboxRow{id: pick}
		payload  string
		queuedAt int64
	)
	if err := o.db.QueryRowContext(o.life, `
		select webhook_url, kind, payload, queued_at from bridge_outbox where id = $1`,
		pick,
	).Scan(&row.webhookURL, &row.kind, &payload, &queuedAt); err != nil {
		return nil, 0, err // the lane alone deletes a session's rows
	}
	row.payload, row.queuedAt = []byte(payload), time.UnixMilli(queuedAt)
	return &row, 0, nil
}

// drain is session's lane: post the oldest due row and settle it, repeat; with none
// due, wait for a wake or the soonest retry.
func (o *Outbox) drain(session string, woken <-chan struct{}) {
	l := &lane{session: session, retries: make(map[int64]*retry), refusing: make(map[string]time.Time)}
	unread := 0
	for o.life.Err() == nil {
		row, wait, err := o.due(l)
		if err != nil {
			if o.life.Err() == nil {
				o.log.Error("the outbox does not read", "session", session, "error", err)
			}
			if !o.awaitWake(nil, deliveryWait(unread)) {
				return
			}
			unread++
			continue
		}
		unread = 0
		if row == nil {
			if !o.awaitWake(woken, wait) {
				return
			}
			continue
		}

		r := l.retries[row.id]
		if r == nil {
			r = &retry{}
		}
		log := o.log.With("session", session, "kind", row.kind, "row", row.id)
		err = o.post(session, row)
		if o.life.Err() == nil {
			o.answers(o.openbsp.at(row.webhookURL).Base(), row.id, err)
		}
		l.heard(row, r, err)
		if err == nil {
			if err = o.remove(row.id); err == nil {
				delete(l.retries, row.id)
				continue
			}
			err = fmt.Errorf("delivered, and not deleted: %w", err) // posted again; the receiver files by id, so twice is once
		} else if o.life.Err() != nil {
			return // cut short by Close: it is posted again
		} else if gone, goneErr := o.letGo(session, row, r, err); gone {
			delete(l.retries, row.id)
			continue
		} else if goneErr != nil {
			err = errors.Join(err, goneErr)
		}
		again := deliveryWait(r.failed)
		if deliveryVerdict(err) == faulted {
			again = FILE_RETRY[min(r.faults, len(FILE_RETRY))-1]
		}
		r.failed++
		r.next = time.Now().Add(again)
		l.retries[row.id] = r
		log.Warn("a post failed, and is tried again", "try", r.failed, "in", again, "error", err)
	}
}

// letGo ends a row's tries when its last one says so, answering whether it did: its
// content refused, or its session's window over. A medium's end is not its row's, which
// goes on at once without it.
func (o *Outbox) letGo(session string, row *outboxRow, r *retry, cause error) (bool, error) {
	var lost *mediumError
	medium := errors.As(cause, &lost)
	why := deliveryVerdict(cause)
	if why == faulted {
		if medium && r.file != lost.medium.ID {
			r.file, r.faults = lost.medium.ID, 0
		}
		if r.faults++; r.faults > len(FILE_RETRY) {
			why = refused
		}
	}
	terms, err := o.stream.terms(o.life, session)
	if err != nil {
		return false, err
	}
	log := o.log.With("session", session, "kind", row.kind, "row", row.id, "error", cause)
	switch late := o.now().Sub(row.queuedAt) >= terms.window; {
	case why != refused && !late && !(medium && lost.once):
		return false, nil
	case medium:
		if err = o.goWithout(session, row, lost); err == nil {
			log.Error("a file is not delivered, and its item goes without it")
		}
	case why == refused:
		if err = o.refuse(session, terms, row, cause); err == nil {
			log.Error("the receiver refuses what an item says: dropped, and said with a gap")
		}
	default:
		if err = o.expire(session, terms, o.now().Add(-terms.window)); err == nil {
			log.Error("undelivered past the window: dropped with every item as old, and said with a gap", "since", stamp(row.queuedAt))
		}
	}
	return err == nil, err
}

// awaitWake returns on a wake, or once wait is over; a negative wait is a wake alone.
// It answers false when the outbox closes.
func (o *Outbox) awaitWake(woken <-chan struct{}, wait time.Duration) bool {
	var over <-chan time.Time
	if wait >= 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		over = timer.C
	}
	select {
	case <-woken:
	case <-over:
	case <-o.closing:
		return false
	}
	return true
}

func deliveryWait(failed int) time.Duration {
	return DELIVERY_BACKOFF[min(failed, len(DELIVERY_BACKOFF)-1)]
}

// expire drops session's rows queued before cutoff, or at it, and queues, in the same
// write, the gap each receiver they were owed to is owed in their place: it is posted,
// retried, and given its own window, as the rows were. A receiver the session no longer
// posts to is owed a gap for what it lost now, and none for its earlier gaps, so one that
// never comes back is let go.
func (o *Outbox) expire(session string, terms owedTerms, cutoff time.Time) error {
	return o.stream.write(o.life, session, func(ctx context.Context, tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, `
			select id, webhook_url, kind, payload, queued_at from bridge_outbox
			where session = $1 and queued_at <= $2 order by id`, session, cutoff.UnixMilli())
		if err != nil {
			return err
		}
		defer rows.Close()
		var (
			receivers []string
			lost      = map[string]*loss{}
			ids       []int64
		)
		for rows.Next() {
			var (
				id                 int64
				url, kind, payload string
				queuedAt           int64
			)
			if err := rows.Scan(&id, &url, &kind, &payload, &queuedAt); err != nil {
				return err
			}
			if lost[url] == nil {
				lost[url] = &loss{}
				receivers = append(receivers, url)
			}
			lost[url].add(kind, []byte(payload), time.UnixMilli(queuedAt))
			ids = append(ids, id)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		rows.Close()
		for _, id := range ids {
			if err := deleteOwed(ctx, tx, id); err != nil {
				return err
			}
		}
		for _, url := range receivers {
			if !lost[url].reported(terms.held && terms.delivery == deliveryPush && terms.webhookURL == url) {
				continue
			}
			if err := o.insertGap(ctx, tx, session, url, terms.agentID, lost[url].extra(gapWindow)); err != nil {
				return err
			}
		}
		return nil
	})
}

// refuse drops a row whose content its receiver refuses, and queues the gap that says so
// in the same write. A gap that is itself refused is not said again: a receiver that
// takes none would be told of each for ever.
func (o *Outbox) refuse(session string, terms owedTerms, row *outboxRow, cause error) error {
	var lost loss
	lost.add(row.kind, row.payload, row.queuedAt)
	return o.stream.write(o.life, session, func(ctx context.Context, tx *sql.Tx) error {
		if err := deleteOwed(ctx, tx, row.id); err != nil || lost.fresh == 0 {
			return err
		}
		extra := lost.extra(gapRefused)
		var answer *ResponseError
		if errors.As(cause, &answer) {
			extra["status"] = answer.Status
		}
		return o.insertGap(ctx, tx, session, row.webhookURL, terms.agentID, extra)
	})
}

func (o *Outbox) insertGap(ctx context.Context, tx *sql.Tx, session, webhookURL, agentID string, extra map[string]any) error {
	gap, err := o.stream.wordEntry(keyWord(session, agentID, "gap", extra))
	if err != nil {
		return err
	}
	return o.insertOwed(ctx, tx, session, webhookURL, gap)
}

// remove drops a row the receiver took.
func (o *Outbox) remove(id int64) error {
	return o.inTx(func(tx *sql.Tx) error { return deleteOwed(o.life, tx, id) })
}

// deleteOwed deletes a row, and whatever media of its the receiver never had.
func deleteOwed(ctx context.Context, tx *sql.Tx, id int64) error {
	for _, what := range []string{
		`bridge_outbox_parts where medium in (select id from bridge_outbox_media where item = $1)`,
		`bridge_outbox_media where item = $1`,
	} {
		if _, err := tx.ExecContext(ctx, `delete from `+what, id); err != nil {
			return err
		}
	}
	_, err := tx.ExecContext(ctx, `delete from bridge_outbox where id = $1`, id)
	return err
}

func (o *Outbox) inTx(do func(tx *sql.Tx) error) error {
	tx, err := o.db.BeginTx(o.life, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := do(tx); err != nil {
		return err
	}
	return tx.Commit()
}

type verdict int

const (
	delivered verdict = iota
	// Whoever was asked read it and will not take it; asked again, it says the same.
	refused
	// Telegram fails at a file, link up and no flood.
	faulted
	// Anything else, which says nothing of what was asked: the network, a timeout, a rate
	// limit, a receiver that is broken, away, or not set up for the bridge yet.
	unreachable
)

// disowned answers whether a receiver read a word and will have none of it, for a reason
// that is its own and not the word's: no such path, no such token. Broken, busy or away,
// it says nothing.
func disowned(err error) bool {
	var answer *ResponseError
	return errors.As(err, &answer) && answer.Status < http.StatusInternalServerError &&
		answer.Status != http.StatusRequestTimeout && answer.Status != http.StatusTooManyRequests
}

// deliveryVerdict reads why a post failed: the receiver's answer, or none; or, of a
// medium it has yet to be handed, Telegram's (downloadVerdict).
func deliveryVerdict(err error) verdict {
	if err == nil {
		return delivered
	}
	var lost *mediumError
	medium := errors.As(err, &lost)
	if medium && lost.unread {
		return downloadVerdict(lost.err)
	}
	var answer *ResponseError
	if !errors.As(err, &answer) {
		return unreachable
	}
	switch answer.Status {
	case http.StatusBadRequest, http.StatusRequestEntityTooLarge, http.StatusUnprocessableEntity:
		return refused
	case http.StatusPaymentRequired, http.StatusUnsupportedMediaType:
		// a file its receiver has no room for, or no use: the message is worth more now
		// than with it later
		if medium {
			return refused
		}
	}
	return unreachable
}
