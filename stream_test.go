package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"
)

// A session's batches and its lifecycle words are one stream, in the order they
// happened: the consumer hears the logout after the last batch before it.
func TestBatchesAndWordsAreOneStream(t *testing.T) {
	b := newBridge(t)
	session := b.pair(testOwner)
	b.deliver(session, messageBatch("777000222", "before"))
	if err := b.outbox.Say(b.ctx, session, session.word("logged_out", map[string]any{"cause": "revoked"})); err != nil {
		t.Fatal(err)
	}
	items := b.items(session)
	if len(items) != 2 || items[0].Type != itemBatch || items[1].Type != itemEvent {
		t.Fatalf("items = %+v, want the batch and then the word", items)
	}
	var batch WebhookBatch
	decode(t, items[0].Body, &batch)
	if batch.Session != testKey.String() || batch.OrganizationAddress != testAddress || batch.Messages[0].ExternalID != "before" {
		t.Errorf("batch = %s", items[0].Body)
	}
	var word SessionEvent
	decode(t, items[1].Body, &word)
	if word.Event != "logged_out" || word.Session != testKey.String() || word.Owner != testOwner ||
		word.OrganizationID != testOwner || word.Address != testAddress {
		t.Errorf("word = %s", items[1].Body)
	}
}

// A read answers what follows its cursor, oldest first, and deletes what the
// cursor passed: until then an item is answered again, to the next process too.
// Another owner's session of the same number reads a stream of its own.
func TestAReadAcknowledgesThroughItsCursor(t *testing.T) {
	b := newBridge(t)
	session, theirs := b.pair(testOwner), b.pair("globex")
	for _, id := range []string{"a", "b", "c"} {
		b.deliver(session, messageBatch("777000222", id))
	}
	b.deliver(theirs, messageBatch("777000222", "theirs"))

	read := func(after string) []StreamItem {
		t.Helper()
		cursor, err := streamCursor(after)
		if err != nil {
			t.Fatal(err)
		}
		items, err := b.stream.Read(b.ctx, testKey.String(), cursor, STREAM_LIMIT, 0)
		if err != nil {
			t.Fatal(err)
		}
		return items
	}
	first := read("")
	if len(first) != 3 {
		t.Fatalf("first read = %d items, want the session's 3", len(first))
	}
	if again := read(""); len(again) != 3 || again[0].Cursor != first[0].Cursor {
		t.Fatalf("an unacknowledged read is not answered again: %+v", again)
	}
	b.restart()
	if rest := read(first[0].Cursor); len(rest) != 2 || rest[0].Cursor != first[1].Cursor || rest[1].Cursor != first[2].Cursor {
		t.Fatalf("after the first: %+v", rest)
	}
	if left := read(""); len(left) != 2 {
		t.Fatalf("what the cursor passed is not gone: %d left, want 2", len(left))
	}
	if done := read(first[2].Cursor); len(done) != 0 {
		t.Fatalf("read through the last: %+v", done)
	}
	if left, _ := b.stream.Read(b.ctx, theirs.key().String(), 0, STREAM_LIMIT, 0); len(left) != 1 {
		t.Errorf("another session's stream was touched: %+v", left)
	}
}

// With nothing owed a read waits, and answers the moment an item lands; with
// nothing landing it answers empty once its wait is over.
func TestAReadWaitsForTheNextItem(t *testing.T) {
	b := newBridge(t)
	session := b.pair(testOwner)
	start := time.Now()
	if items, err := b.stream.Read(b.ctx, testKey.String(), 0, STREAM_LIMIT, 30*time.Millisecond); err != nil || len(items) != 0 ||
		time.Since(start) < 30*time.Millisecond {
		t.Fatalf("an empty wait answered %+v, %v after %s", items, err, time.Since(start))
	}

	got := make(chan []StreamItem)
	go func() {
		items, _ := b.stream.Read(context.Background(), testKey.String(), 0, STREAM_LIMIT, 10*time.Second)
		got <- items
	}()
	time.Sleep(50 * time.Millisecond)
	b.deliver(session, messageBatch("777000222", "landed"))
	select {
	case items := <-got:
		if len(items) != 1 {
			t.Fatalf("woke with %+v", items)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the read never woke")
	}
}

// An item, its media and what the bridge remembers of it are written together or
// not at all, and nothing is answered of what did not land. Catches a crash
// between an item and its index leaving one without the other.
func TestAnItemIsWrittenWithWhatGoesWithIt(t *testing.T) {
	b := newBridge(t)
	session := b.pair(testOwner)
	entry, _ := batchEntry(session.key(), messageBatch("777000222", "a"), StreamMedium{ID: randomID(), MimeType: "image/jpeg"})
	broken := errors.New("the disk is full")
	err := b.outbox.Append(b.ctx, session, []streamEntry{entry}, func(context.Context, *sql.Tx) error { return broken })
	if !errors.Is(err, broken) {
		t.Fatalf("Append = %v", err)
	}
	var media int
	if err := b.store.DB.QueryRow(`select count(*) from bridge_stream_media`).Scan(&media); err != nil || media != 0 {
		t.Errorf("%d media of an item that did not land (%v)", media, err)
	}
	if items := b.items(session); len(items) != 0 {
		t.Errorf("an item that did not land is read: %+v", items)
	}
}

// A medium is there until the item naming it is acknowledged, and is its
// session's alone; a page's, which no item names, and anything owed go once the
// window passes. Where Telegram holds the bytes is never in the item.
func TestAMediumGoesWithTheItemNamingIt(t *testing.T) {
	b := newBridge(t)
	session := b.pair(testOwner)
	photo := StreamMedium{ID: randomID(), MimeType: "image/jpeg", Name: "foto.jpg", Size: 4,
		Source: mediumSource{Kind: "photo", ID: 9007199254740993, AccessHash: -6417323312212361234, FileReference: []byte{1, 2}, Size: "x"}}
	batch := messageBatch("777000222", "photo")
	batch.Messages[0].Content.File = &FilePayload{MimeType: "image/jpeg", URI: photo.uri()}
	b.deliver(session, batch, photo)

	if other, _ := b.stream.Medium(b.ctx, "5491155550100@globex", photo.ID); other != nil {
		t.Error("another session reads the medium")
	}
	if got, err := b.stream.Medium(b.ctx, testKey.String(), photo.ID); err != nil || got == nil || !reflect.DeepEqual(*got, photo) {
		t.Fatalf("medium = %+v, %v; want %+v", got, err, photo)
	}
	items := b.items(session)
	if body := string(items[0].Body); strings.Contains(body, "6417323312212361234") || strings.Contains(body, "AQI=") {
		t.Errorf("an item carries a platform secret: %s", body)
	}
	b.drain(session)
	if got, _ := b.stream.Medium(b.ctx, testKey.String(), photo.ID); got != nil {
		t.Error("the medium outlived its item")
	}

	page := StreamMedium{ID: randomID(), MimeType: "video/mp4"}
	if err := b.stream.KeepMedia(b.ctx, testKey.String(), []StreamMedium{page}); err != nil {
		t.Fatal(err)
	}
	b.stream.sweep(b.ctx)
	if got, _ := b.stream.Medium(b.ctx, testKey.String(), page.ID); got == nil {
		t.Error("a page's medium went before the window")
	}
	b.pass(13 * time.Hour)
	b.stream.sweep(b.ctx)
	if got, _ := b.stream.Medium(b.ctx, testKey.String(), page.ID); got != nil {
		t.Error("a page's medium stayed past the window")
	}
}

// Each session's items are owed for its own window. Past it they are dropped, and
// a gap in their place counts them and names their chats; a gap itself lost is
// folded into the next one, so a consumer that comes back late still hears it.
// Catches an item dropped without a word, and one session's window deciding for
// another's.
func TestItemsPastTheWindowAreAGap(t *testing.T) {
	b := newBridge(t)
	short, long := b.pair(testOwner), b.pair("globex")
	if err := b.SetWindow(b.ctx, long, 72); err != nil {
		t.Fatal(err)
	}
	for _, session := range []*Session{short, long} {
		b.deliver(session, messageBatch("777000222", "a"))
		b.deliver(session, messageBatch("-1001234567890", "b"))
	}
	from := stamp(b.now())
	b.pass(20 * time.Hour)
	b.stream.sweep(b.ctx)

	if items := b.items(long); len(items) != 2 {
		t.Errorf("a 72-hour session's items after 20 hours: %d, want 2", len(items))
	}
	words := b.words(short)
	if len(words) != 1 || len(b.items(short)) != 1 || words[0].Event != "gap" {
		t.Fatalf("a 12-hour session after 20 hours: %+v", words)
	}
	want := map[string]any{"cause": "window", "from": from, "to": from, "count": float64(2),
		"chats": []any{"777000222", "-1001234567890"}}
	if !reflect.DeepEqual(words[0].Extra, want) {
		t.Errorf("gap = %v, want %v", words[0].Extra, want)
	}

	b.deliver(short, messageBatch("-4123456789", "c"))
	b.pass(13 * time.Hour)
	b.stream.sweep(b.ctx)
	words = b.words(short)
	if len(words) != 1 || words[0].Extra["count"] != float64(3) || len(words[0].Extra["chats"].([]any)) != 3 || words[0].Extra["from"] != from {
		t.Errorf("a gap past the window is not in the next: %+v", words)
	}
}

// The stream over HTTP: a cursor it never handed out acknowledges nothing, a read echoes the
// rule's revision, and a session that is gone is read for what it owes and then
// is a 404.
func TestPullOverHTTP(t *testing.T) {
	b := newBridge(t)
	session := b.pair(testOwner)
	path := "/sessions/" + testKey.String()
	pull := func(body string) pullAnswer {
		t.Helper()
		resp, data := b.request(http.MethodPost, path+"/pull", body)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("pull %s: %d %s", body, resp.StatusCode, data)
		}
		var answer pullAnswer
		decode(t, data, &answer)
		return answer
	}
	if empty := pull(`{"wait": 0}`); len(empty.Items) != 0 || empty.Items == nil || empty.Cursor != "" || empty.FilterRevision != nil {
		t.Errorf("an empty stream: %+v", empty)
	}
	b.rule(session, `{"revision": "9f2c41d0", "mode": "all"}`)
	b.deliver(session, messageBatch("777000222", "a"))
	b.deliver(session, messageBatch("777000222", "b"))
	answer := pull(``)
	if len(answer.Items) != 2 || answer.Cursor != answer.Items[1].Cursor || answer.FilterRevision == nil || *answer.FilterRevision != "9f2c41d0" {
		t.Fatalf("answer = %+v", answer)
	}
	if again := pull(`{"after": "500000"}`); len(again.Items) != 2 || again.Cursor != answer.Cursor {
		t.Errorf("a cursor the stream never handed out answers %+v", again)
	}
	if resp, data := b.request(http.MethodPost, path+"/pull", `{"after": "the beginning"}`); resp.StatusCode != http.StatusBadRequest {
		t.Errorf("what is no cursor: %d %s", resp.StatusCode, data)
	}
	if one := pull(`{"limit": 1}`); len(one.Items) != 1 || one.Cursor != answer.Items[0].Cursor {
		t.Errorf("a read of one: %+v", one)
	}

	if err := b.forget(b.ctx, session); err != nil {
		t.Fatal(err)
	}
	if last := pull(`{"after": "` + answer.Items[0].Cursor + `"}`); len(last.Items) != 1 {
		t.Fatalf("what a gone session owes: %+v", last)
	}
	if done := pull(`{"after": "` + answer.Cursor + `"}`); len(done.Items) != 0 || done.Cursor != answer.Cursor {
		t.Fatalf("acknowledging its last: %+v", done)
	}
	resp, data := b.request(http.MethodPost, path+"/pull", `{}`)
	if r := refusalOf(t, resp, data); resp.StatusCode != http.StatusNotFound || r.Code != "unknown_session" {
		t.Errorf("a gone session that owes nothing: %d %s", resp.StatusCode, data)
	}
}

// A consumer keeps its cursor as its session moves to another bridge, or as the bridge's
// store is put back to an earlier day: it acknowledges nothing there, and everything is
// read. Catches items deleted that nobody read, until the store's ids pass the cursor.
func TestACursorTheStreamNeverHandedOutAcknowledgesNothing(t *testing.T) {
	b := newBridge(t)
	session := b.pair(testOwner)
	pull := func(after string) pullAnswer {
		t.Helper()
		_, data := b.request(http.MethodPost, "/sessions/"+testKey.String()+"/pull", `{"wait": 0, "after": "`+after+`"}`)
		var answer pullAnswer
		decode(t, data, &answer)
		return answer
	}
	if answer := pull("7"); len(answer.Items) != 0 || answer.Cursor != "7" {
		t.Errorf("with nothing owed: %+v", answer)
	}
	for _, id := range []string{"a", "b", "c"} {
		b.deliver(session, messageBatch("777000222", id))
	}
	first := pull("7")
	if len(first.Items) != 3 {
		t.Fatalf("another store's cursor reads %+v", first)
	}
	for _, id := range []string{"d", "e"} { // written, and handed to nobody yet
		b.deliver(session, messageBatch("777000222", id))
	}
	if answer := pull(fmt.Sprint(streamID(t, first.Cursor) + 1)); len(answer.Items) != 5 {
		t.Errorf("a cursor above the last handed out, on an item of the stream's, reads %d", len(answer.Items))
	}
	b.restart()
	if answer := pull(first.Cursor); len(answer.Items) != 2 {
		t.Errorf("its own, after a restart, reads %+v", answer)
	}
}

func streamID(t *testing.T, cursor string) int64 {
	t.Helper()
	id, err := streamCursor(cursor)
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// A window is asked within the bridge's bounds and kept in the session's row,
// which is what survives a restart.
func TestAWindowIsAskedWithinTheBridgesBounds(t *testing.T) {
	b := newBridge(t)
	b.pair(testOwner)
	path := "/sessions/" + testKey.String()
	window := func(method, body string) (int, int) {
		t.Helper()
		resp, data := b.request(method, path, body)
		var status SessionStatus
		_ = json.Unmarshal(data, &status)
		return resp.StatusCode, status.WindowHours
	}
	if code, hours := window(http.MethodGet, ``); code != http.StatusOK || hours != 12 {
		t.Errorf("a session that asked none: %d, %d hours", code, hours)
	}
	if code, hours := window(http.MethodPatch, `{"window_hours": 72}`); code != http.StatusOK || hours != 72 {
		t.Errorf("72 hours: %d, %d", code, hours)
	}
	for _, body := range []string{`{"window_hours": 169}`, `{"window_hours": -1}`} {
		if code, _ := window(http.MethodPatch, body); code != http.StatusUnprocessableEntity {
			t.Errorf("%s: %d, want 422", body, code)
		}
	}
	b.restart()
	if _, hours := window(http.MethodGet, ``); hours != 72 {
		t.Errorf("after a restart the window is %d hours", hours)
	}
	if code, hours := window(http.MethodPatch, `{"window_hours": 0}`); code != http.StatusOK || hours != 12 {
		t.Errorf("back to the bridge's: %d, %d", code, hours)
	}
}

// Sessions are listed by owner, each with what a consumer reads of it: its own
// chat, by its user id, which is not the number it is named by.
func TestSessionsAreListedByOwner(t *testing.T) {
	b := newBridge(t)
	b.pair(testOwner)
	b.pair("globex")
	list := func(query string) []SessionStatus {
		t.Helper()
		_, data := b.request(http.MethodGet, "/sessions"+query, "")
		var answer struct{ Sessions []SessionStatus }
		decode(t, data, &answer)
		return answer.Sessions
	}
	if all := list(""); len(all) != 2 {
		t.Errorf("every session: %+v", all)
	}
	mine := list("?owner=acme")
	if len(mine) != 1 || mine[0].Session != testKey.String() || mine[0].OwnChat != "777000111" || mine[0].Delivery != "pull" {
		t.Errorf("acme's: %+v", mine)
	}
	if resp, _ := b.request(http.MethodGet, "/sessions/5491155550100@nobody", ""); resp.StatusCode != http.StatusNotFound {
		t.Errorf("a session of no owner: %d", resp.StatusCode)
	}
}
