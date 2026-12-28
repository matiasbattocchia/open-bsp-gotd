package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"sync"
	"time"
)

// Push (API.md, Push): the bridge posts to the address a session's pairing named what a
// pull of its stream answers, and takes a 2xx for the next pull's cursor. So a session
// that pushes is one more reader of a stream, a lane here rather than its consumer: the
// items, their order, their media and what becomes of them are the stream's, and none of
// it is written twice.

// PUSH_WAIT is how long a consumer is given to answer a post: it fetches the files the
// post names first. One that hangs for as long holds its own session and no other.
const PUSH_WAIT = 15 * time.Minute

// DELIVERY_BACKOFF is the wait before post number N+1 of what a consumer did not take, by
// posts already failed; the last rung repeats. A retry that ever succeeds mostly does
// within minutes, so the ladder climbs fast and then stays at a minute, which is all an
// outage costs past its recovery.
var DELIVERY_BACKOFF = []time.Duration{
	1 * time.Second,
	2 * time.Second,
	4 * time.Second,
	8 * time.Second,
	16 * time.Second,
	32 * time.Second,
	1 * time.Minute,
}

func deliveryWait(failed int) time.Duration {
	return DELIVERY_BACKOFF[min(failed, len(DELIVERY_BACKOFF)-1)]
}

// pushHTTP posts to the consumers, each post under its own deadline (PUSH_WAIT). A
// redirect is an answer as any other that is no 2xx: the bearer goes where the pairing
// said and nowhere else.
var pushHTTP = &http.Client{
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

// isHTTP answers whether a stream can be posted to raw.
func isHTTP(raw string) bool {
	at, err := url.Parse(raw)
	return err == nil && (at.Scheme == "http" || at.Scheme == "https") && at.Host != ""
}

// How a session's stream reaches its consumer: posted by the bridge, or read.
const (
	deliveryPush = "push"
	deliveryPull = "pull"
)

// posting is where a session's stream is posted, and the most items a post carries. The
// zero value is a stream its consumer pulls.
type posting struct {
	url   string
	limit int
}

func (p posting) delivery() string {
	if p.url == "" {
		return deliveryPull
	}
	return deliveryPush
}

// deliveryAsk is what a pairing, an import or an update of a session says of its delivery,
// Limit nil when it says none.
type deliveryAsk struct {
	Delivery   string `json:"delivery"`
	WebhookURL string `json:"webhook_url"`
	Limit      *int   `json:"limit"`
}

// over is the ask with what it leaves unsaid as it is now. A session that is to pull from
// here on has no address, and no limit, to keep.
func (a deliveryAsk) over(now posting) deliveryAsk {
	if a.Delivery == "" {
		a.Delivery = now.delivery()
	}
	if a.Delivery != deliveryPush || now.url == "" {
		return a
	}
	if a.WebhookURL == "" {
		a.WebhookURL = now.url
	}
	if a.Limit == nil {
		a.Limit = &now.limit
	}
	return a
}

// badDelivery is a delivery that cannot be as it is asked, and why.
type badDelivery string

func (b badDelivery) Error() string { return string(b) }

// posting is how a stream is delivered as it is asked, or badDelivery: posted, unless it
// asks to be pulled.
func (a deliveryAsk) posting() (posting, error) {
	switch a.Delivery {
	case "", deliveryPush:
		if !isHTTP(a.WebhookURL) {
			return posting{}, badDelivery("webhook_url is required: the http or https address the session's stream is posted to")
		}
		asked := 0
		if a.Limit != nil {
			asked = *a.Limit
		}
		return posting{url: a.WebhookURL, limit: streamLimit(asked)}, nil
	case deliveryPull:
		if a.WebhookURL != "" || a.Limit != nil {
			return posting{}, badDelivery("a session that pulls names no webhook_url and no limit: nobody is posted to, and each pull has a limit of its own")
		}
		return posting{}, nil
	}
	return posting{}, badDelivery(`delivery must be "push" or "pull"`)
}

// pushes are the sessions whose streams the bridge posts, a lane each, by session key.
type pushes struct {
	mu    sync.Mutex
	lanes map[string]*pushLane
}

// pushLane posts one session's stream to one address.
type pushLane struct {
	to   posting
	stop context.CancelFunc
	over chan struct{} // closed once it posts nothing more
}

// pushTo has the stream of key posted as to says from now on, and in no other way: a post
// still under way as before is given up, its items owed to this one. With no address
// nothing is posted: the session's consumer pulls.
func (m *Manager) pushTo(key string, to posting) {
	m.pushes.mu.Lock()
	defer m.pushes.mu.Unlock()
	before := m.pushes.lanes[key]
	if before != nil {
		if before.to == to {
			return
		}
		before.stop()
		delete(m.pushes.lanes, key)
	}
	if to.url == "" {
		return
	}
	ctx, stop := context.WithCancel(m.life)
	lane := &pushLane{to: to, stop: stop, over: make(chan struct{})}
	if m.pushes.lanes == nil {
		m.pushes.lanes = make(map[string]*pushLane)
	}
	m.pushes.lanes[key] = lane
	go func() {
		defer close(lane.over)
		defer stop()
		if before != nil {
			<-before.over // one post at a time
		}
		m.push(ctx, key, to)
	}()
}

// pushing answers whether the stream of key is posted.
func (m *Manager) pushing(key string) bool {
	m.pushes.mu.Lock()
	defer m.pushes.mu.Unlock()
	return m.pushes.lanes[key] != nil
}

// startPushes posts on what an earlier process left, a session it no longer holds
// included: what it owes is owed all the same.
func (m *Manager) startPushes(ctx context.Context) error {
	pushed, err := m.store.Pushes(ctx)
	if err != nil {
		return err
	}
	for key, to := range pushed {
		m.pushTo(key, to)
	}
	return nil
}

// stopPushes returns once nothing is posted any more, the manager's life over. A post it
// gave up is still owed, and the next start posts it.
func (m *Manager) stopPushes() {
	m.pushes.mu.Lock()
	lanes := make([]*pushLane, 0, len(m.pushes.lanes))
	for _, lane := range m.pushes.lanes {
		lane.stop()
		lanes = append(lanes, lane)
	}
	m.pushes.mu.Unlock()
	for _, lane := range lanes {
		<-lane.over
	}
}

// push reads the stream of key as a consumer that pulls does, and posts each answer: one
// it takes is acknowledged by the next read, and one it does not is posted again
// from the oldest item owed, after DELIVERY_BACKOFF. It returns once ctx is done, or once
// the stream owes nothing and no session feeds it.
func (m *Manager) push(ctx context.Context, key string, to posting) {
	taken, failed := "", 0
	for {
		answer, err := m.pulled(ctx, key, taken, to.limit, STREAM_WAIT) // what was taken is acknowledged first, ctx done or not
		if ctx.Err() != nil {
			return
		}
		ended := false
		switch {
		case err != nil:
		case len(answer.Items) == 0:
			ended, err = m.endPush(ctx, key)
		default:
			err = m.postAnswer(ctx, to.url, answer)
		}
		if ended {
			return
		}
		if err == nil {
			taken, failed = answer.Cursor, 0
			continue
		}
		if ctx.Err() != nil {
			return
		}
		wait := deliveryWait(failed)
		failed++
		m.log.Warn("a stream's post failed, and is tried again", "session", key, "try", failed, "in", wait, "error", err)
		if sleep(ctx, wait) != nil {
			return
		}
	}
}

// postAnswer posts one answer of a stream, and answers nil when it was taken.
func (m *Manager) postAnswer(ctx context.Context, url string, answer pullAnswer) error {
	body, err := json.Marshal(answer)
	if err != nil {
		return err
	}
	ctx, done := context.WithTimeout(ctx, PUSH_WAIT)
	defer done()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(plainJSON(body)))
	if err != nil {
		return withoutLink(err)
	}
	req.Header.Set("Authorization", "Bearer "+m.cfg.BridgeToken)
	req.Header.Set(contractHeader, contractServed)
	req.Header.Set("Content-Type", "application/json")
	resp, err := pushHTTP.Do(req)
	if err != nil {
		return withoutLink(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return fmt.Errorf("the consumer answered %d", resp.StatusCode)
	}
	return nil
}

// endPush forgets where the stream of key is posted once no session feeds it and it owes
// nothing, and answers whether it did. A pairing of the account that completes meanwhile
// writes the address again, and it is not this one's to forget: they take turns.
func (m *Manager) endPush(ctx context.Context, key string) (ended bool, err error) {
	if parsed, _ := parseSessionKey(key); m.Get(parsed) != nil {
		return false, nil
	}
	m.pairing.Lock()
	defer m.pairing.Unlock()
	if ended, err = m.store.EndPush(ctx, key); ended {
		m.pushes.mu.Lock()
		defer m.pushes.mu.Unlock()
		delete(m.pushes.lanes, key)
	}
	return ended, err
}

// Pushes is how each stream that is posted is, by session key.
func (s *Store) Pushes(ctx context.Context) (map[string]posting, error) {
	rows, err := s.DB.QueryContext(ctx, `select session, url, items from bridge_pushes`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	pushed := make(map[string]posting)
	for rows.Next() {
		var (
			key string
			to  posting
		)
		if err := rows.Scan(&key, &to.url, &to.limit); err != nil {
			return nil, err
		}
		pushed[key] = to
	}
	return pushed, rows.Err()
}

// savePush keeps how the stream of key is posted, or that it is pulled.
func savePush(ctx context.Context, db execer, key string, to posting) error {
	if to.url == "" {
		_, err := db.ExecContext(ctx, `delete from bridge_pushes where session = $1`, key)
		return err
	}
	_, err := db.ExecContext(ctx, `
		insert into bridge_pushes (session, url, items) values ($1, $2, $3)
		on conflict (session) do update set url = excluded.url, items = excluded.items`, key, to.url, to.limit)
	return err
}

// EndPush forgets where the stream of key is posted if nothing in it is owed and nothing
// may feed it any more, and answers whether it did. A session Telegram ended may be
// started again, and keeps its address.
func (s *Store) EndPush(ctx context.Context, key string) (bool, error) {
	done, err := s.DB.ExecContext(ctx, `
		delete from bridge_pushes where session = $1
		and not exists (select 1 from bridge_stream where bridge_stream.session = $1)
		and not exists (select 1 from bridge_sessions where bridge_sessions.session = $1)`, key)
	if err != nil {
		return false, err
	}
	n, err := done.RowsAffected()
	return n > 0, err
}
