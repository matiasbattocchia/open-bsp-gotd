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

// pushes are the sessions whose streams the bridge posts, a lane each, by session key.
type pushes struct {
	mu    sync.Mutex
	lanes map[string]*pushLane
}

// pushLane posts one session's stream to one address.
type pushLane struct {
	url  string
	stop context.CancelFunc
	over chan struct{} // closed once it posts nothing more
}

// pushTo has the stream of key posted to url from now on, and to no other address: a post
// still under way to another is given up, its items owed to this one. With no url nothing
// is posted: the session's consumer pulls.
func (m *Manager) pushTo(key, url string) {
	m.pushes.mu.Lock()
	defer m.pushes.mu.Unlock()
	before := m.pushes.lanes[key]
	if before != nil {
		if before.url == url {
			return
		}
		before.stop()
		delete(m.pushes.lanes, key)
	}
	if url == "" {
		return
	}
	ctx, stop := context.WithCancel(m.life)
	lane := &pushLane{url: url, stop: stop, over: make(chan struct{})}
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
		m.push(ctx, key, url)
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
	for key, url := range pushed {
		m.pushTo(key, url)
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

// push reads the stream of key as a consumer that pulls does, and posts each answer to
// url: one it takes is acknowledged by the next read, and one it does not is posted again
// from the oldest item owed, after DELIVERY_BACKOFF. It returns once ctx is done, or once
// the stream owes nothing and no session feeds it.
func (m *Manager) push(ctx context.Context, key, url string) {
	taken, failed := "", 0
	for {
		answer, err := m.pulled(ctx, key, taken, STREAM_LIMIT, STREAM_WAIT) // what was taken is acknowledged first, ctx done or not
		if ctx.Err() != nil {
			return
		}
		ended := false
		switch {
		case err != nil:
		case len(answer.Items) == 0:
			ended, err = m.endPush(ctx, key)
		default:
			err = m.postAnswer(ctx, url, answer)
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
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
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

// Pushes is where each stream is posted, by session key.
func (s *Store) Pushes(ctx context.Context) (map[string]string, error) {
	rows, err := s.DB.QueryContext(ctx, `select session, url from bridge_pushes`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	pushed := make(map[string]string)
	for rows.Next() {
		var key, url string
		if err := rows.Scan(&key, &url); err != nil {
			return nil, err
		}
		pushed[key] = url
	}
	return pushed, rows.Err()
}

// savePush keeps where the stream of key is posted, "" for one that is pulled.
func savePush(ctx context.Context, db execer, key, url string) error {
	if url == "" {
		_, err := db.ExecContext(ctx, `delete from bridge_pushes where session = $1`, key)
		return err
	}
	_, err := db.ExecContext(ctx, `
		insert into bridge_pushes (session, url) values ($1, $2)
		on conflict (session) do update set url = excluded.url`, key, url)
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
