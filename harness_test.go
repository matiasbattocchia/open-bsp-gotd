package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gotd/td/clock"
	"github.com/gotd/td/telegram"
)

const (
	testAddress = "777000111"
	testOwner   = "acme"
	testUser    = int64(777000111) // the account's own user id, which is its address
	testPhone   = "5491100000100"
)

var testKey = sessionKey{owner: testOwner, address: testAddress}

var testSchemas atomic.Int64

// testDSN is a store of the test's own: a SQLite file, or a schema of the
// Postgres TEST_POSTGRES_URL names, so the whole suite runs on either engine.
func testDSN(t *testing.T) string {
	t.Helper()
	url := os.Getenv("TEST_POSTGRES_URL")
	if url == "" {
		return "file:" + filepath.Join(t.TempDir(), "gotd.db")
	}
	schema := fmt.Sprintf("t%d_%d", os.Getpid(), testSchemas.Add(1))
	db, err := sql.Open("pgx", url)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec("create schema " + schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		db.Exec("drop schema " + schema + " cascade")
		db.Close()
	})
	sep := "?"
	if strings.Contains(url, "?") {
		sep = "&"
	}
	return url + sep + "search_path=" + schema
}

func openTestStore(t *testing.T, dsn string) *Store {
	t.Helper()
	store, err := OpenStore(context.Background(), dsn, "", nil, quiet)
	if err != nil {
		t.Fatal(err)
	}
	return store
}

// bridge is a bridge under test: its sessions on a store of their own, its
// routes served, and a clock the test moves.
type bridge struct {
	*Manager
	t      *testing.T
	dsn    string
	server *httptest.Server
	at     atomic.Int64 // the clock, in milliseconds
	stop   context.CancelFunc
	ctx    context.Context
	fake   *fakeTelegram // what its clients dial, nil while they dial nothing
	sealer *fileSealer   // what seals its keys, nil for none
	off    time.Duration // how far ahead of the true time its machine's clock is

	// How long a call waits for its answer before the test fails, 0 for two minutes.
	patience time.Duration
}

// newBridge is a bridge that holds nothing yet.
func newBridge(t *testing.T) *bridge {
	t.Helper()
	b := &bridge{t: t, dsn: testDSN(t)}
	b.at.Store(time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC).UnixMilli())
	b.open()
	t.Cleanup(func() { b.close() })
	return b
}

func (b *bridge) open() {
	b.t.Helper()
	store := openTestStore(b.t, b.dsn)
	store.now = func() time.Time { return time.UnixMilli(b.at.Load()) }
	if b.sealer != nil {
		store.sealer, store.sealerKind = b.sealer, sealerFile
	}
	cfg := &Config{BridgeToken: "t", WindowHours: 12, WindowMaxHours: 168, AppID: 1, AppHash: strings.Repeat("0", 32)}
	b.Manager = NewManager(cfg, store, quiet)
	b.ctx, b.stop = context.WithCancel(context.Background())
	s := NewServer(cfg, quiet)
	s.hold(b.Manager)
	b.server = httptest.NewServer(s.routes())
	b.machine = offClock{Clock: clock.System, by: b.off}
	b.jitter = func() time.Duration { return 0 }
	b.keysRetry, b.keyDoubtWait = 20*time.Millisecond, 20*time.Millisecond
	b.servers = func(opts *telegram.Options) { opts.Resolver = nowhere{b.t} }
	if b.fake != nil {
		b.servers = b.fake.dial
	}
}

// window gives a session another delivery window.
func (b *bridge) window(session *Session, hours int) {
	b.t.Helper()
	if err := b.Update(b.ctx, session, &hours, deliveryAsk{}); err != nil {
		b.t.Fatal(err)
	}
}

// offClock is a machine's clock that is not on time.
type offClock struct {
	clock.Clock
	by time.Duration
}

func (c offClock) Now() time.Time { return c.Clock.Now().Add(c.by) }

// wire makes the bridge's clients dial a fake Telegram.
func (b *bridge) wire(f *fakeTelegram) {
	b.fake, b.servers = f, f.dial
}

func (b *bridge) close() {
	b.stop()
	b.server.Close()
	b.Stop()
	b.store.Close()
}

// A write that fails is tried again at once.
func init() {
	PERSIST_RETRY, PERSIST_RETRY_MAX = 5*time.Millisecond, 50*time.Millisecond
	PAIRING_KEEP = 3 * time.Second
}

// restart ends the process and starts another on the same store, which holds the
// sessions it finds; a bridge that dials something resumes them. meanwhile runs
// between the two, on a store no client writes.
func (b *bridge) restart(meanwhile ...func()) {
	b.t.Helper()
	b.close()
	b.open()
	for _, do := range meanwhile {
		do()
	}
	if b.fake != nil {
		if err := b.Start(b.ctx); err != nil {
			b.t.Fatal(err)
		}
		return
	}
	rows, err := b.store.Sessions(b.ctx)
	if err != nil {
		b.t.Fatal(err)
	}
	for _, row := range rows {
		b.register(row)
	}
}

// pooled restarts the bridge behind a pooler that can lose the answer to a write that
// landed. Whoever asks runs with TEST_POSTGRES_URL.
func (b *bridge) pooled() *pooler {
	b.t.Helper()
	if os.Getenv("TEST_POSTGRES_URL") == "" {
		b.t.Skip("TEST_POSTGRES_URL is not set")
	}
	between := newPooler(b.t, b.dsn)
	b.dsn = between.dsn
	b.restart()
	return between
}

// pass moves the clock.
func (b *bridge) pass(d time.Duration) {
	b.at.Add(d.Milliseconds())
}

// pair gives the bridge a session of the test's account, or of another owner's.
func (b *bridge) pair(owner string) *Session {
	b.t.Helper()
	row := sessionRow{key: sessionKey{owner: owner, address: testAddress}}
	if err := b.store.SaveSession(b.ctx, b.store.DB, row); err != nil {
		b.t.Fatal(err)
	}
	return b.register(row)
}

// rule writes the session's rule.
func (b *bridge) rule(session *Session, raw string) {
	b.t.Helper()
	rule := ruleOf(b.t, raw)
	if err := b.store.SaveFilter(b.ctx, session.key().String(), rule, nil); err != nil {
		b.t.Fatal(err)
	}
	if err := b.forgetIgnored(b.ctx, session, rule); err != nil {
		b.t.Fatal(err)
	}
}

// request is a call to the bridge's routes, bearer and all.
func (b *bridge) request(method, path, body string, headers ...string) (*http.Response, []byte) {
	b.t.Helper()
	patience := b.patience
	if patience == 0 {
		patience = 2 * time.Minute
	}
	ctx, cancel := context.WithTimeout(context.Background(), patience)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, method, b.server.URL+path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer t")
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		b.t.Fatal(err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(resp.Body)
	return resp, data
}

// items are what the session's stream holds, unacknowledged.
func (b *bridge) items(session *Session) []StreamItem {
	b.t.Helper()
	items, err := b.stream.Read(b.ctx, session.key().String(), 0, 1000, 0)
	if err != nil {
		b.t.Fatal(err)
	}
	return items
}

// batches are the stream's batches, decoded, in order.
func (b *bridge) batches(session *Session) []WebhookBatch {
	b.t.Helper()
	return b.batchesIn(b.items(session))
}

func (b *bridge) batchesIn(items []StreamItem) []WebhookBatch {
	b.t.Helper()
	var batches []WebhookBatch
	for _, item := range items {
		if item.Type == itemBatch {
			var batch WebhookBatch
			decode(b.t, item.Body, &batch)
			batches = append(batches, batch)
		}
	}
	return batches
}

// words are the stream's lifecycle words, in order.
func (b *bridge) words(session *Session) []SessionEvent {
	b.t.Helper()
	var words []SessionEvent
	for _, item := range b.items(session) {
		if item.Type == itemEvent {
			var word SessionEvent
			decode(b.t, item.Body, &word)
			words = append(words, word)
		}
	}
	return words
}

func decode(t *testing.T, raw []byte, into any) {
	t.Helper()
	if err := json.Unmarshal(raw, into); err != nil {
		t.Fatalf("%s: %v", raw, err)
	}
}

// drain acknowledges everything in the session's stream.
func (b *bridge) drain(session *Session) {
	b.t.Helper()
	b.acknowledges(session, b.items(session))
}

// acknowledges acknowledges items read of the session's stream, and none that landed
// since.
func (b *bridge) acknowledges(session *Session, items []StreamItem) {
	b.t.Helper()
	if len(items) == 0 {
		return
	}
	last, _ := streamCursor(items[len(items)-1].Cursor)
	if _, err := b.stream.acknowledge(b.ctx, session.key().String(), last); err != nil {
		b.t.Fatal(err)
	}
}

// eventually waits for what another goroutine is to bring about: longer than any takes with
// the race detector on, on a machine busy with something else.
func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for deadline := time.Now().Add(3 * time.Minute); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatalf("%s: never", what)
}

// ruleOf is a rule as a consumer writes it, compiled.
func ruleOf(t *testing.T, raw string) *filterRule {
	t.Helper()
	var rule filterRule
	decode(t, []byte(raw), &rule)
	if err := rule.compile(); err != nil {
		t.Fatalf("rule %s: %v", raw, err)
	}
	return &rule
}

// messageBatch is a batch of one message, id, in chat.
func messageBatch(chat, id string) WebhookBatch {
	return WebhookBatch{Messages: []WebhookMessage{{
		ExternalID: id, ConversationAddress: chat, SenderAddress: chat,
		Content: MessageContent{Version: "1", Type: "text", Kind: "text", Text: id},
	}}}
}

// deliver appends a batch to the session's stream.
func (b *bridge) deliver(session *Session, batch WebhookBatch, media ...StreamMedium) {
	b.t.Helper()
	entry, err := batchEntry(session.key(), batch, media...)
	if err == nil {
		err = b.stream.Append(b.ctx, session, []streamEntry{entry})
	}
	if err != nil {
		b.t.Fatal(err)
	}
}
