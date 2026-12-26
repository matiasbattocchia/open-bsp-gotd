package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

// What fails is tried again at once, and Telegram's faults are soon taken for good.
func init() {
	DELIVERY_BACKOFF = []time.Duration{2 * time.Millisecond, 10 * time.Millisecond}
	FILE_RETRY = []time.Duration{time.Millisecond, 2 * time.Millisecond, 5 * time.Millisecond, 10 * time.Millisecond}
	LAST_POSTS = 2 * time.Second
	WORD_PATIENCE = 60 * time.Millisecond
}

// receiver is a push session's, whose answer to each post is answer's, by what the post
// is: a word's event, a batch's first external id, `contact:` and its first person, or
// `media:` and the first bytes of a file. It keeps, in order, the posts it took, and
// every post it was asked to take. It is open-bsp-whatsmeow's with this platform's name
// in the paths: it reads what that bridge's receivers do, and nothing this one adds.
type receiver struct {
	t      *testing.T
	mu     sync.Mutex
	answer func(post string) int
	header http.Header
	took   []string
	asked  []string
	bodies map[string]string
	at     *httptest.Server
}

func newReceiver(t *testing.T, answer func(post string) int) *receiver {
	t.Helper()
	r := &receiver{t: t, answer: answer, bodies: map[string]string{}}
	r.at = httptest.NewServer(r)
	t.Cleanup(r.at.Close)
	return r
}

func (r *receiver) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodPost || req.Header.Get("Authorization") != "Bearer t" {
		r.t.Errorf("the receiver is asked %s %s, authorized by %q", req.Method, req.URL.Path, req.Header.Get("Authorization"))
	}
	var post, body, reply string
	switch {
	case strings.HasSuffix(req.URL.Path, "/telegram-webhook/media"):
		file, header, err := req.FormFile("file")
		if errors.Is(err, io.ErrUnexpectedEOF) { // the bridge stopped while it posted
			return
		}
		if err != nil {
			r.t.Error(err)
			return
		}
		data, _ := io.ReadAll(file)
		post = "media:" + string(data[:min(len(data), 8)])
		reply = fmt.Sprintf(`{"uri":"internal://media/%d/%s"}`, len(data), header.Filename)
		body = strings.Join([]string{req.FormValue("organization_address"), req.FormValue("folder"), req.FormValue("name"), header.Header.Get("Content-Type"), req.FormValue("session")}, "|")
	case strings.HasSuffix(req.URL.Path, "/telegram-webhook"), strings.HasSuffix(req.URL.Path, "/telegram-management/sessions/events"):
		raw, _ := io.ReadAll(req.Body)
		var said struct {
			Event    string           `json:"event"`
			Extra    map[string]any   `json:"extra"`
			Messages []WebhookMessage `json:"messages"`
			Edits    []WebhookEdit    `json:"edits"`
			Contacts []WebhookContact `json:"contacts"`
		}
		decode(r.t, raw, &said)
		body = string(raw)
		switch {
		case said.Event == "connected" && said.Extra["device"] == nil: // no pairing's: its line came back
			post = "reconnected"
		case said.Event != "":
			post = said.Event
		case len(said.Messages) > 0:
			post = said.Messages[0].ExternalID
		case len(said.Edits) > 0:
			post = "edit:" + said.Edits[0].OriginalMessageID
		case len(said.Contacts) > 0:
			post = "contact:" + said.Contacts[0].Address
		}
		if (said.Event != "") != strings.HasSuffix(req.URL.Path, "/events") || req.Header.Get("Content-Type") != "application/json" {
			r.t.Errorf("%s is posted to %s as %s", post, req.URL.Path, req.Header.Get("Content-Type"))
		}
	default:
		r.t.Errorf("nothing is posted to %s", req.URL.Path)
	}
	r.mu.Lock()
	r.asked = append(r.asked, post)
	status := r.answer(post)
	for name, values := range r.header {
		w.Header()[name] = values
	}
	if status == http.StatusOK {
		r.took = append(r.took, post)
		r.bodies[post] = body
	}
	r.mu.Unlock()
	if status == 0 { // dies with the post in its hands
		panic(http.ErrAbortHandler)
	}
	if status != http.StatusOK {
		http.Error(w, "no "+post, status)
		return
	}
	_, _ = io.WriteString(w, reply)
}

// answers changes what the receiver says from here on, and the headers it says it with.
func (r *receiver) answers(answer func(post string) int, header ...string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.answer, r.header = answer, http.Header{}
	for i := 0; i+1 < len(header); i += 2 {
		r.header.Set(header[i], header[i+1])
	}
}

func (r *receiver) seen() (took, asked []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.took), slices.Clone(r.asked)
}

// batch is the batch the receiver took under post, and word the word.
func (r *receiver) batch(post string) (batch WebhookBatch) {
	r.t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	decode(r.t, []byte(r.bodies[post]), &batch)
	return batch
}

func (r *receiver) word(post string) (word SessionEvent) {
	r.t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	decode(r.t, []byte(r.bodies[post]), &word)
	return word
}

func takesAll(string) int { return http.StatusOK }

func down(string) int { return http.StatusServiceUnavailable }

// only answers status to one post, and takes the others.
func only(one string, status int) func(string) int {
	return func(post string) int {
		if post == one {
			return status
		}
		return http.StatusOK
	}
}

// pushing gives the bridge a session that posts to r, with a Telegram to call.
func (b *bridge) pushing(r *receiver) (*Session, *fakeTelegram) {
	b.t.Helper()
	row := sessionRow{key: testKey, userID: testUser, delivery: deliveryPush, webhookURL: r.at.URL}
	if err := b.store.SaveSession(b.ctx, b.store.DB, row); err != nil {
		b.t.Fatal(err)
	}
	session := b.register(row)
	f := b.answering(session)
	session.link.noteSaid(wordConnected)
	return session, f
}

func (b *bridge) say(session *Session, event string, extra map[string]any) {
	b.t.Helper()
	if err := b.outbox.Say(b.ctx, session, session.word(event, extra)); err != nil {
		b.t.Fatal(err)
	}
}

// outboxed is how many rows and media the outbox holds.
func (b *bridge) outboxed() (rows, media int) {
	b.t.Helper()
	if err := b.store.DB.QueryRow(`
		select (select count(*) from bridge_outbox), (select count(*) from bridge_outbox_media)`).Scan(&rows, &media); err != nil {
		b.t.Fatal(err)
	}
	return rows, media
}

func (b *bridge) owesNothing() {
	b.t.Helper()
	eventually(b.t, "the outbox owes nothing", func() bool { rows, media := b.outboxed(); return rows+media == 0 })
}

// resume is restart for a session with no client: its lanes go on where they were.
func (b *bridge) resume(meanwhile ...func()) {
	b.t.Helper()
	b.restart(meanwhile...)
	if err := b.outbox.Start(b.ctx); err != nil {
		b.t.Fatal(err)
	}
}

func expectPosts(t *testing.T, what string, got []string, want ...string) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s: %v, not %v", what, got, want)
	}
}

// A push session's items are posted, oldest first, words among batches, each to the path
// its kind has, and nothing of them is left behind. Catches a session's items kept in a
// stream nobody reads.
func TestAPushSessionsItemsArePosted(t *testing.T) {
	b := newBridge(t)
	r := newReceiver(t, takesAll)
	session, _ := b.pushing(r)
	b.say(session, "connected", map[string]any{"device": "abc"})
	b.deliver(session, messageBatch(beaChat, "a"))
	b.deliver(session, messageBatch(beaChat, "b"))
	b.say(session, "disconnected", nil)
	b.owesNothing()
	took, _ := r.seen()
	expectPosts(t, "the receiver took", took, "connected", "a", "b", "disconnected")
	if batch := r.batch("a"); batch.Session != testKey.String() || batch.OrganizationAddress != testAddress {
		t.Errorf("a batch is of %q, %q", batch.Session, batch.OrganizationAddress)
	}
	word := r.word("connected")
	if word.Session != testKey.String() || word.OrganizationID != testOwner || word.Address != testAddress || word.ID == "" ||
		word.Timestamp != stamp(b.now()) || word.ID == r.word("disconnected").ID {
		t.Errorf("a word is %+v", word)
	}
	if items := b.items(session); len(items) != 0 {
		t.Errorf("a push session's stream holds %+v", items)
	}
}

// Whatever a receiver answers but a refusal of what it was sent is tried again: a token
// it does not know yet, a path it does not have yet, a redirect. Catches a rotated token
// or a deploy that loses traffic for good, and a redirect whose page counts as a
// delivery.
func TestAnAnswerThatSaysNothingOfTheItemIsTriedAgain(t *testing.T) {
	b := newBridge(t)
	r := newReceiver(t, takesAll)
	session, _ := b.pushing(r)
	for _, status := range []int{0, 301, 302, 303, 307, 308, 401, 402, 403, 404, 408, 409, 410, 429, 500, 501, 502, 503, 504, 520, 529} {
		id := fmt.Sprint("a", status)
		r.answers(func(string) int { return status }, "Location", r.at.URL+"/telegram-webhook")
		b.deliver(session, messageBatch(beaChat, id))
		tries := func() (n int) {
			_, asked := r.seen()
			for _, post := range asked {
				if post == id {
					n++
				}
			}
			return n
		}
		eventually(t, id+" is tried again", func() bool { return tries() > 2 })
		r.answers(takesAll)
		b.owesNothing()
		if took, _ := r.seen(); took[len(took)-1] != id {
			t.Errorf("answered %d, the receiver ends up with %v", status, took)
		}
	}
}

// A refusal of what an item says drops it and says so: a gap of its own cause, naming
// the chat, in the item's place. The gap that is itself refused is not said for ever.
// Catches a message lost in silence, and a receiver that takes no gap told of each.
func TestARefusedItemLeavesAGap(t *testing.T) {
	for _, status := range []int{400, 413, 422} {
		b := newBridge(t)
		r := newReceiver(t, only("poison", status))
		session, _ := b.pushing(r)
		b.deliver(session, messageBatch(beaChat, "poison"))
		b.deliver(session, messageBatch(teamChat, "next"))
		b.owesNothing()
		took, asked := r.seen()
		slices.Sort(took) // the gap comes after what was written before the refusal
		expectPosts(t, "the receiver took", took, "gap", "next")
		if n := len(asked); n != 3 {
			t.Errorf("%d: %d posts, not the refused one, the next and the gap: %v", status, n, asked)
		}
		if extra := r.word("gap").Extra; extra["cause"] != "refused" || extra["count"] != 1.0 || extra["status"] != float64(status) ||
			!reflect.DeepEqual(extra["chats"], []any{beaChat}) || extra["from"] != stamp(b.now()) {
			t.Errorf("the gap says %v", extra)
		}
		r.answers(func(string) int { return status })
		b.deliver(session, messageBatch(beaChat, "other"))
		b.owesNothing()
	}
}

// A batch that waits lets the ones behind it go, and what one process could not post the
// next one does, first and whole. Catches one batch the receiver chokes on holding up a
// session, and what was owed lost with the process.
func TestWhatIsOwedOutlivesTheProcess(t *testing.T) {
	b := newBridge(t)
	r := newReceiver(t, only("a", 500))
	session, _ := b.pushing(r)
	b.deliver(session, messageBatch(beaChat, "a"))
	b.deliver(session, messageBatch(beaChat, "b"))
	b.deliver(session, messageBatch(beaChat, "c"))
	eventually(t, "the others go by", func() bool { took, _ := r.seen(); return len(took) == 2 })
	r.answers(down)
	b.deliver(session, messageBatch(beaChat, "d"))
	b.resume(func() { r.answers(takesAll) })
	b.owesNothing()
	took, _ := r.seen()
	expectPosts(t, "the receiver took", took, "b", "c", "a", "d")
}

// Past the window what is owed goes, media and all, and the receiver is told by a gap as
// surely as it would have been told what was lost. A receiver the session posts to no
// more, that stays away, is let go in the end. Catches an outage that loses messages in
// silence, and a gap posted for ever to an address nobody answers at.
func TestPastTheWindowAGapSaysSo(t *testing.T) {
	b := newBridge(t)
	r := newReceiver(t, down)
	session, _ := b.pushing(r)
	b.deliver(session, messageBatch(beaChat, "a"))
	b.pass(time.Hour)
	b.deliver(session, messageBatch(teamChat, "b"), StreamMedium{ID: randomID(), Source: mediumSource{Kind: "photo"}})
	b.pass(11*time.Hour + 30*time.Minute)
	eventually(t, "the first is let go, and the second is not", func() bool {
		var kinds string
		_ = b.store.DB.QueryRow(`select min(kind) || max(kind) from bridge_outbox having count(*) = 2`).Scan(&kinds)
		return kinds == "batchevent"
	})
	r.answers(takesAll)
	b.owesNothing()
	took, _ := r.seen()
	slices.Sort(took)
	expectPosts(t, "the receiver took", took, "b", "gap")
	if extra := r.word("gap").Extra; extra["cause"] != "window" || extra["count"] != 1.0 || !reflect.DeepEqual(extra["chats"], []any{beaChat}) {
		t.Errorf("the gap says %v", extra)
	}

	r.answers(down)
	b.deliver(session, messageBatch(beaChat, "c"))
	if _, err := b.store.DB.Exec(`update bridge_sessions set webhook_url = 'https://elsewhere.example'`); err != nil {
		t.Fatal(err)
	}
	b.pass(13 * time.Hour)
	eventually(t, "what it lost is said", func() bool {
		var gaps int
		_ = b.store.DB.QueryRow(`select count(*) from bridge_outbox where kind = 'event'`).Scan(&gaps)
		return gaps == 1
	})
	b.pass(13 * time.Hour)
	b.owesNothing()
}

// Words keep their order however often one is tried: the receiver's last is what
// happened last. The batches between them go on. Catches a `disconnected` landing after
// the `connected` that answered it.
func TestWordsKeepTheirOrder(t *testing.T) {
	b := newBridge(t)
	r := newReceiver(t, only("disconnected", 503))
	session, _ := b.pushing(r)
	b.say(session, "disconnected", nil)
	b.say(session, "connected", nil)
	b.deliver(session, messageBatch(beaChat, "a"))
	eventually(t, "the batch goes by a word that waits", func() bool { took, _ := r.seen(); return len(took) == 1 })
	r.answers(takesAll)
	b.owesNothing()
	took, _ := r.seen()
	expectPosts(t, "the receiver took", took, "a", "disconnected", "reconnected")
}

// A request's history_done is the end of its batches, whatever each of them waits for,
// and nothing else of the session waits for it. Catches a consumer told a chat's history
// is whole before its last page came.
func TestHistoryDoneComesAfterItsBatches(t *testing.T) {
	b := newBridge(t)
	r := newReceiver(t, only("old", 503))
	session, _ := b.pushing(r)
	batch := messageBatch(beaChat, "old")
	batch.History, batch.Request = true, "r1"
	b.deliver(session, batch)
	b.say(session, "history_done", map[string]any{"request": "r1", "chat": beaChat, "messages": 1, "reason": "complete"})
	b.say(session, "history_done", map[string]any{"request": "r2", "chat": teamChat, "messages": 0, "reason": "complete"})
	b.say(session, "disconnected", nil)
	eventually(t, "the rest goes by", func() bool { took, _ := r.seen(); return len(took) == 2 })
	if done := r.word("history_done"); done.Extra["request"] != "r2" {
		t.Errorf("the request ended before its batch: %v", done.Extra)
	}
	r.answers(takesAll)
	b.owesNothing()
	took, _ := r.seen()
	expectPosts(t, "the receiver took", took, "history_done", "disconnected", "old", "history_done")
}

// A receiver that answers and will have none of the session's words, for want of a place
// for them or a token, holds nothing back for longer than WORD_PATIENCE: batches go, and
// later words are tried, while the refused one still is. One that is broken or away holds
// what is behind a pairing's word for as long as it is. Catches a receiver with no route
// for words that never hears a message.
func TestAWordRefusedHoldsNothingBackForLong(t *testing.T) {
	for _, status := range []int{401, 403, 404, 405, 301} {
		b := newBridge(t)
		begun := time.Now()
		r := newReceiver(t, func(post string) int {
			if post == "connected" || post == "disconnected" {
				return status
			}
			return http.StatusOK
		})
		session, _ := b.pushing(r)
		b.say(session, "connected", map[string]any{"device": "abc"})
		b.deliver(session, messageBatch(beaChat, "a"))
		eventually(t, "the batch goes by a refused word", func() bool { took, _ := r.seen(); return len(took) == 1 })
		if held := time.Since(begun); held < WORD_PATIENCE {
			t.Errorf("%d: the word held the batch back %s", status, held)
		}
		b.say(session, "disconnected", nil)
		b.say(session, "banned", nil)
		eventually(t, "so does a later word", func() bool { took, _ := r.seen(); return slices.Contains(took, "banned") })
		eventually(t, "the two refused words alone are owed", func() bool { rows, _ := b.outboxed(); return rows == 2 })
		r.answers(takesAll)
		b.owesNothing()
	}
	for _, status := range []int{0, 408, 429, 500, 503} {
		b := newBridge(t)
		r := newReceiver(t, only("connected", status))
		session, _ := b.pushing(r)
		b.say(session, "connected", map[string]any{"device": "abc"})
		b.deliver(session, messageBatch(beaChat, "a"))
		time.Sleep(3 * WORD_PATIENCE)
		if _, asked := r.seen(); slices.Contains(asked, "a") {
			t.Errorf("%d: a batch goes by the word that makes its account known: %v", status, asked)
		}
		r.answers(takesAll)
		b.owesNothing()
		took, _ := r.seen()
		expectPosts(t, "the receiver took", took, "connected", "a")
	}
}

// A file over what the bridge holds crosses as it is read, whole, and is tried once: a
// receiver that is away then costs its message the file. Catches a large file held in
// memory or in the store, and one a receiver chokes on tried for a day.
func TestAFileTooLargeToHoldIsTriedOnce(t *testing.T) {
	b := newBridge(t)
	r := newReceiver(t, takesAll)
	session, f := b.pushing(r)
	data := bytes.Repeat([]byte("0123456789abcdef"), (MEDIA_MAX+MEDIA_PART)/16)
	f.holdsFile(data, "new")
	b.hears(session, message(b.withFile(5, inTeam(), len(data), "new")))
	b.owesNothing()
	if file := r.batch(external(teamChat, 5)).Messages[0].Content.File; file.URI != fmt.Sprintf("internal://media/%d/plan.pdf", len(data)) {
		t.Errorf("the file is named %+v", file)
	}
	r.answers(func(post string) int {
		if strings.HasPrefix(post, "media:") {
			return http.StatusServiceUnavailable
		}
		return http.StatusOK
	})
	b.hears(session, message(b.withFile(6, inTeam(), len(data), "new")))
	b.owesNothing()
	_, asked := r.seen()
	if n := len(slices.DeleteFunc(asked, func(post string) bool { return post != "media:01234567" })); n != 2 {
		t.Errorf("two files are tried %d times", n)
	}
	line := r.batch(external(teamChat, 6)).Messages[0]
	if errs := fmt.Sprint(line.Status["errors"]); line.Content.Kind != "media_placeholder" || !strings.Contains(errs, "store media: media upload responded 503") {
		t.Errorf("the message is %s", jsonOf(t, line))
	}
}

// Rows that fail slower than they wait to be tried again leave the ones behind them their
// turn. Catches a session that posts nothing more for two messages its receiver hangs on.
func TestSlowFailuresLeaveTheRestTheirTurn(t *testing.T) {
	b := newBridge(t)
	r := newReceiver(t, func(post string) int {
		if post == "c" {
			return http.StatusOK
		}
		time.Sleep(3 * DELIVERY_BACKOFF[len(DELIVERY_BACKOFF)-1])
		return http.StatusServiceUnavailable
	})
	session, _ := b.pushing(r)
	for _, id := range []string{"a", "b", "c"} {
		b.deliver(session, messageBatch(beaChat, id))
	}
	eventually(t, "the third is posted", func() bool {
		took, _ := r.seen()
		return slices.Contains(took, "c")
	})
	before := map[string]int{}
	_, asked := r.seen()
	for _, post := range asked {
		before[post]++
	}
	eventually(t, "the others are tried again still", func() bool {
		tries := map[string]int{}
		_, asked := r.seen()
		for _, post := range asked {
			tries[post]++
		}
		return tries["a"] > before["a"] && tries["b"] > before["b"]
	})
}

// A receiver that takes nothing is asked for one row at a time, however many it is owed,
// and is posted all of them once it is back. Catches an outage met with every row owed,
// each on a backoff of its own.
func TestAReceiverThatIsAwayIsAskedOnceAtATime(t *testing.T) {
	b := newBridge(t)
	r := newReceiver(t, down)
	session, _ := b.pushing(r)
	last := DELIVERY_BACKOFF[len(DELIVERY_BACKOFF)-1]
	begun := time.Now()
	for i := range 60 {
		b.deliver(session, messageBatch(beaChat, fmt.Sprint(i)))
	}
	eventually(t, "it is asked, and asked again", func() bool { _, asked := r.seen(); return len(asked) > RECEIVER_TRIES+20 })
	_, asked := r.seen()
	if most := RECEIVER_TRIES + len(DELIVERY_BACKOFF) + int(time.Since(begun)/last); len(asked) > most {
		t.Errorf("it is asked %d times in %s, not %d at most", len(asked), time.Since(begun), most)
	}
	r.answers(takesAll)
	b.owesNothing()
	if took, _ := r.seen(); len(took) != 60 {
		t.Errorf("it took %d", len(took))
	}
}

// A few rows a receiver keeps failing at say nothing of the receiver: what comes next is
// posted at once, for as long as they fail. Catches a batch it answers 5xx to taken for an
// outage, which held up the next by up to a minute.
func TestABatchThatKeepsFailingHoldsUpNothing(t *testing.T) {
	b := newBridge(t)
	begun := time.Now()
	r := newReceiver(t, func(post string) int {
		if strings.HasPrefix(post, "bad") {
			return http.StatusInternalServerError
		}
		return http.StatusOK
	})
	session, _ := b.pushing(r)
	tries := func() int {
		_, asked := r.seen()
		return len(slices.DeleteFunc(asked, func(post string) bool { return !strings.HasPrefix(post, "bad") }))
	}
	for i := 1; i < RECEIVER_TRIES; i++ {
		b.deliver(session, messageBatch(beaChat, fmt.Sprint("bad", i)))
		from := tries()
		eventually(t, "they are tried many times", func() bool {
			if left := b.outbox.left(begun); len(left) != 0 {
				t.Fatalf("with %d rows it fails at, the receiver is left alone: %v", i, left)
			}
			return tries() > from+4*RECEIVER_TRIES
		})
	}
	b.deliver(session, messageBatch(beaChat, "good"))
	eventually(t, "the next is taken", func() bool { took, _ := r.seen(); return slices.Contains(took, "good") })
	r.answers(down)
	b.deliver(session, messageBatch(beaChat, "one more"))
	eventually(t, "a receiver that takes nothing is left alone", func() bool { return len(b.outbox.left(begun)) != 0 })
	r.answers(takesAll)
	b.owesNothing()
}

// A receiver hears of an account before anything of it. Catches a new account's first
// messages refused by a receiver that does not know it yet.
func TestAPairingsConnectedComesFirst(t *testing.T) {
	b := newBridge(t)
	r := newReceiver(t, down)
	session, _ := b.pushing(r)
	b.say(session, "connected", map[string]any{"device": "abc"})
	b.deliver(session, messageBatch(beaChat, "a"))
	eventually(t, "the word is tried again", func() bool { _, asked := r.seen(); return len(asked) > 3 })
	r.answers(takesAll)
	b.owesNothing()
	took, asked := r.seen()
	expectPosts(t, "the receiver took", took, "connected", "a")
	if slices.Index(asked, "a") < len(asked)-1 {
		t.Errorf("the receiver was asked %v", asked)
	}
}

// A receiver that asks to be left alone is, by everything owed to it, and not for longer
// than it asked. Catches a rate limit met with every row behind the one that hit it.
func TestRetryAfterIsHonoured(t *testing.T) {
	b := newBridge(t)
	r := newReceiver(t, takesAll)
	r.answers(func(string) int { return 429 }, "Retry-After", "1")
	session, _ := b.pushing(r)
	begun := time.Now()
	b.deliver(session, messageBatch(beaChat, "a"))
	eventually(t, "it is asked once", func() bool { _, asked := r.seen(); return len(asked) == 1 })
	b.deliver(session, messageBatch(beaChat, "b"))
	time.Sleep(200 * time.Millisecond)
	if _, asked := r.seen(); len(asked) != 1 {
		t.Errorf("a receiver to be left alone is asked %v", asked)
	}
	r.answers(takesAll)
	b.owesNothing()
	if waited := time.Since(begun); waited < time.Second || waited > 20*time.Second {
		t.Errorf("waited %s, not a second", waited)
	}
	took, _ := r.seen()
	expectPosts(t, "the receiver took", took, "a", "b")
}

// A slow receiver is given its time, one post at once, and a bridge that stops waits for
// it a moment and no longer: what was not answered is posted again. Catches a stop that
// hangs on a receiver, or loses what it cut.
func TestAStopDoesNotHangOnAReceiver(t *testing.T) {
	b := newBridge(t)
	hang := make(chan struct{})
	r := newReceiver(t, takesAll)
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		_, _ = io.Copy(io.Discard, req.Body)
		select {
		case <-hang:
		case <-req.Context().Done():
		}
	}))
	defer slow.Close()
	defer close(hang)
	session, _ := b.pushing(&receiver{at: slow})
	b.deliver(session, messageBatch(beaChat, "a"))
	begun := time.Now()
	b.resume(func() {
		if took := time.Since(begun); took > LAST_POSTS+5*time.Second {
			t.Errorf("a stop took %s", took)
		}
		if rows, _ := b.outboxed(); rows != 1 {
			t.Errorf("a post cut short leaves %d rows", rows)
		}
		if _, err := b.store.DB.Exec(`update bridge_outbox set webhook_url = $1`, r.at.URL); err != nil {
			t.Fatal(err)
		}
	})
	b.owesNothing()
	took, _ := r.seen()
	expectPosts(t, "the receiver took", took, "a")
}

// A push session's file is read from Telegram, handed over before the message that names
// it, and named by the receiver's uri. While the receiver will not take it, it is kept:
// Telegram is read once more after the first try however often it is tried, and the next
// process hands it over. One the
// receiver has is not handed over again when it dies between the file and the batch.
// Catches a message with a file nobody can open, and an outage that reads a file from
// Telegram a thousand times.
func TestAFileIsHandedOverBeforeItsMessage(t *testing.T) {
	b := newBridge(t)
	r := newReceiver(t, down)
	session, f := b.pushing(r)
	data := bytes.Repeat([]byte("0123456789abcdef"), MEDIA_PART/16+3)
	f.holdsFile(data, "new")
	b.hears(session, message(b.withFile(5, inTeam(), len(data), "new")), message(b.wrote(6, inTeam(), bea.ID, "hi")))
	eventually(t, "the file is tried again, and lets the next message pass", func() bool {
		_, asked := r.seen()
		return slices.Contains(asked, external(teamChat, 6)) && len(slices.DeleteFunc(asked, func(post string) bool { return post != "media:01234567" })) > 3
	})
	if n := f.count("upload.getFile"); n != 4 {
		t.Errorf("Telegram is asked for the file's two parts %d times", n)
	}
	file := external(teamChat, 5)
	if _, asked := r.seen(); slices.Contains(asked, file) {
		t.Errorf("the receiver was asked %v", asked)
	}
	dies := 0
	b.resume(func() {
		r.answers(func(post string) int {
			if post == file && dies < 3 {
				dies++
				return 0
			}
			return http.StatusOK
		})
	})
	b.owesNothing()
	_, asked := r.seen()
	took, _ := r.seen()
	if n := len(slices.DeleteFunc(took, func(post string) bool { return post != "media:01234567" })); n != 1 || dies != 3 {
		t.Errorf("the file is handed over %d times, the batch after %d deaths: %v", n, dies, asked)
	}
	line := r.batch(file).Messages[0]
	if want := fmt.Sprintf("internal://media/%d/plan.pdf", len(data)); line.Content.Type != "file" || line.Content.File.URI != want || line.Status["errors"] != nil {
		t.Errorf("the message is %s", jsonOf(t, line))
	}
	if posted := r.bodies["media:01234567"]; posted != testAddress+"||plan.pdf|application/pdf|"+testKey.String() {
		t.Errorf("the file is posted as %s", posted)
	}
}

// external is a message's id as its batch names it.
func external(chat string, id int) string { return externalID(testAddress, chat, id) }

// A file its receiver will not take, or that Telegram will not hand over, costs its
// message the file alone: it goes at once, a placeholder that says why, whole in
// everything else. Catches words lost for a picture.
func TestAMessageGoesWithoutAFileItCannotHave(t *testing.T) {
	refusesFile := func(status int) func(string) int {
		return func(post string) int {
			if strings.HasPrefix(post, "media:") {
				return status
			}
			return http.StatusOK
		}
	}
	for _, tc := range []struct {
		name   string
		answer func(string) int
		file   func(*tg.UploadGetFileRequest) (bin.Encoder, error)
		size   int
		why    string
	}{
		{"refused", refusesFile(413), nil, 4, "store media: media upload responded 413: no media:"},
		{"no room", refusesFile(402), nil, 4, "store media: media upload responded 402: no media:"},
		{"gone", takesAll, func(*tg.UploadGetFileRequest) (bin.Encoder, error) { return nil, tgerr.New(400, "LOCATION_INVALID") }, 4,
			"download media: Telegram no longer has this medium"},
		{"failing", takesAll, func(*tg.UploadGetFileRequest) (bin.Encoder, error) { return nil, tgerr.New(500, "INTERNAL") }, 4,
			"download media: rpc error code 500"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newBridge(t)
			r := newReceiver(t, tc.answer)
			session, f := b.pushing(r)
			f.holdsFile([]byte("jpeg"), "new")
			if tc.file != nil {
				when(f, tc.file)
			}
			b.hears(session, message(b.withFile(5, inTeam(), tc.size, "new")))
			b.owesNothing()
			line := r.batch(external(teamChat, 5)).Messages[0]
			errs, _ := line.Status["errors"].([]any)
			if line.Content.Type != "data" || line.Content.Kind != "media_placeholder" || line.Content.Text != "a file" ||
				line.Content.File.Name != "plan.pdf" || line.Content.File.URI != "" || len(errs) != 1 ||
				!strings.HasPrefix(fmt.Sprint(errs[0]), tc.why) {
				t.Errorf("the message is %s, wanted %q", jsonOf(t, line), tc.why)
			}
		})
	}
}

// Each file of a document has the tries of its own. Catches a file given up for the
// failures of the one before it.
func TestEachFileOfADocumentHasItsTries(t *testing.T) {
	b := newBridge(t)
	r := newReceiver(t, takesAll)
	session, _ := b.pushing(r)
	tries := map[string]int{}
	b.outbox.open = func(_ context.Context, _ string, medium StreamMedium, _ int64) (io.Reader, error) {
		if tries[medium.Name]++; tries[medium.Name] > len(FILE_RETRY) {
			return strings.NewReader(medium.Name), nil
		}
		return nil, tgerr.New(500, "INTERNAL")
	}
	b.deliver(session, messageBatch(beaChat, "a"),
		StreamMedium{ID: "0000000000000001", MimeType: "image/jpeg", Name: "one", Size: 3},
		StreamMedium{ID: "0000000000000002", MimeType: "image/jpeg", Name: "two", Size: 3})
	b.owesNothing()
	took, _ := r.seen()
	expectPosts(t, "the receiver took", took, "media:one", "media:two", "a")
}

// A file out of reach is waited for as long as its message is owed, the other messages
// going by, and past the window the message goes without it: nothing of its words is
// lost, whoever was away. A session that ended has none to hand over. Catches a message
// dropped for its picture.
func TestAFileOutOfReachIsWaitedFor(t *testing.T) {
	b := newBridge(t)
	r := newReceiver(t, takesAll)
	session, f := b.pushing(r)
	when(f, func(*tg.UploadGetFileRequest) (bin.Encoder, error) { return nil, tgerr.New(420, "FLOOD_WAIT_3000") })
	b.hears(session, message(b.withFile(5, inTeam(), 4, "new")), message(b.wrote(6, inTeam(), bea.ID, "hi")))
	eventually(t, "the other message goes by", func() bool { took, _ := r.seen(); return slices.Contains(took, external(teamChat, 6)) })
	time.Sleep(100 * time.Millisecond) // more than a file Telegram fails at is given
	if rows, media := b.outboxed(); rows != 1 || media != 1 {
		t.Fatalf("with its account flooded, %d rows and %d media are owed", rows, media)
	}
	b.pass(13 * time.Hour)
	b.owesNothing()
	if line := r.batch(external(teamChat, 5)).Messages[0]; line.Content.Kind != "media_placeholder" || line.Content.Text != "a file" {
		t.Errorf("past the window the message is %s", jsonOf(t, line))
	}

	b.hears(session, message(b.withFile(7, inTeam(), 4, "new")))
	if err := b.forget(b.ctx, session); err != nil {
		t.Fatal(err)
	}
	b.owesNothing()
	if line := r.batch(external(teamChat, 7)).Messages[0]; !strings.Contains(fmt.Sprint(line.Status), "its session ended") {
		t.Errorf("of a session that ended the message is %s", jsonOf(t, line))
	}
}

// An edit that brings a new file is handed over as a message is, and one whose file
// cannot be keeps its words.
func TestAnEditsFileIsHandedOverToo(t *testing.T) {
	b := newBridge(t)
	r := newReceiver(t, takesAll)
	session, _ := b.pushing(r)
	b.outbox.open = func(_ context.Context, _ string, medium StreamMedium, _ int64) (io.Reader, error) {
		if medium.Name == "gone.jpg" {
			return nil, errGone
		}
		return strings.NewReader("jpeg"), nil
	}
	for _, name := range []string{"a.jpg", "gone.jpg"} {
		medium := StreamMedium{ID: randomID(), MimeType: "image/jpeg", Name: name, Source: mediumSource{Kind: "photo"}}
		b.deliver(session, WebhookBatch{Edits: []WebhookEdit{{
			OriginalMessageID: name, ConversationAddress: beaChat, Text: "new", File: &FilePayload{MimeType: "image/jpeg", URI: medium.uri(), Name: name},
		}}}, medium)
	}
	b.owesNothing()
	if edit := r.batch("edit:a.jpg").Edits[0]; edit.File.URI != "internal://media/4/a.jpg" || edit.Text != "new" {
		t.Errorf("the edit is %s", jsonOf(t, edit))
	}
	if edit := r.batch("edit:gone.jpg").Edits[0]; edit.File.URI != "" || edit.File.Name != "gone.jpg" || edit.Text != "new" {
		t.Errorf("the edit whose file is gone is %s", jsonOf(t, edit))
	}
}

// A profile's picture is handed over once, filed apart, and named by the receiver's uri
// from then on, until Telegram shows another. Whoever asks meanwhile is told of none.
// Catches a picture uploaded at every read, and a uri answered that opens nothing.
func TestAPictureIsHandedOverOnce(t *testing.T) {
	b := newBridge(t)
	r := newReceiver(t, down)
	session, f := b.pushing(r)
	photo := int64(900)
	when(f, func(*tg.UploadGetFileRequest) (bin.Encoder, error) {
		return &tg.UploadFile{Type: &tg.StorageFileJpeg{}, Bytes: []byte("jpeg")}, nil
	})
	when(f, func(*tg.UsersGetFullUserRequest) (bin.Encoder, error) {
		user := *bea
		user.SetPhoto(&tg.UserProfilePhoto{PhotoID: photo, DCID: 2})
		return &tg.UsersUserFull{FullUser: tg.UserFull{ID: bea.ID, About: "hey"}, Users: []tg.UserClass{&user}}, nil
	})
	b.hears(session, message(b.wrote(6, inTeam(), bea.ID, "hi")))
	path := "/sessions/" + session.key().String() + "/people/" + beaChat
	read := func() string {
		t.Helper()
		resp, raw := b.request("GET", path, "")
		var person personAnswer
		decode(t, raw, &person)
		if resp.StatusCode != 200 || person.Profile == nil {
			t.Fatalf("the person answered %d %s", resp.StatusCode, raw)
		}
		return person.Profile.Picture
	}
	if picture := read(); picture != "" {
		t.Errorf("a picture nobody has is answered as %q", picture)
	}
	r.answers(takesAll)
	b.owesNothing()
	uri := "internal://media/4/" + beaChat + ".jpg"
	if picture := read(); picture != uri {
		t.Errorf("the picture handed over is answered as %q", picture)
	}
	b.owesNothing()
	posted := r.bodies["media:jpeg"]
	if posted != testAddress+"|pictures|"+beaChat+".jpg|image/jpeg|"+testKey.String() {
		t.Errorf("the picture is posted as %s", posted)
	}
	var said struct {
		Contacts []struct {
			Extra struct{ Profile ProfileData }
		}
	}
	decode(t, []byte(r.bodies["contact:"+beaChat]), &said)
	if got := said.Contacts[0].Extra.Profile; got.Picture != uri || got.About != "hey" {
		t.Errorf("the profile posted is %+v", got)
	}
	photo++
	if picture := read(); picture != "" {
		t.Errorf("a new picture is answered as %q", picture)
	}
	b.owesNothing()
	took, _ := r.seen()
	if n := len(slices.DeleteFunc(took, func(post string) bool { return post != "media:jpeg" })); n != 2 {
		t.Errorf("two pictures are handed over %d times", n)
	}
}

// How a session is delivered is asked at its pairing: posted unless it asks to pull, to
// a receiver named there or the bridge's. Catches a client written for the WhatsApp
// bridge whose session nobody posts.
func TestAPairingNamesItsConsumer(t *testing.T) {
	b := newBridge(t)
	for body, want := range map[string]int{
		`{"owner":"a"}`:                                                             400,
		`{"owner":"a","delivery":"push"}`:                                           400,
		`{"owner":"a","webhook_url":"receiver/functions"}`:                          400,
		`{"owner":"a","webhook_url":"ftp://receiver"}`:                              400,
		`{"owner":"a","delivery":"pull","webhook_url":"https://receiver.example"}`:  400,
		`{"owner":"a","delivery":"post","webhook_url":"https://receiver.example"}`:  400,
		`{"owner":"a","phone_number":"x","webhook_url":"https://receiver.example"}`: 200,
		`{"owner":"a","phone_number":"x","delivery":"pull"}`:                        200,
	} {
		if resp, raw := b.request("POST", "/sessions", body); resp.StatusCode != want {
			t.Errorf("%s answered %d %s", body, resp.StatusCode, raw)
		}
	}
	b.cfg.OpenBSPURL = "https://receiver.example"
	if resp, raw := b.request("POST", "/sessions", `{"owner":"a","phone_number":"x"}`); resp.StatusCode != 200 {
		t.Errorf("a bridge with a receiver of its own answered %d %s", resp.StatusCode, raw)
	}
}

// A session paired again to another consumer takes nothing from the one it had: that one
// hears it was replaced, and is still owed what it was owed, where it was. The new one
// starts knowing nobody. Catches items lost, or read by the wrong consumer, when a
// session moves from pull to push and back.
func TestASessionChangesConsumers(t *testing.T) {
	b, f := newWiredBridge(t)
	when(f, func(*tg.AuthLogOutRequest) (bin.Encoder, error) { return &tg.AuthLoggedOut{}, nil })
	pair := func(consumer string) *Session {
		t.Helper()
		f.takesCode("12345", false)
		_, state, _ := b.step("POST", "/sessions", `{"owner":"acme","phone_number":"5491155550100",`+consumer+`}`)
		status, state, _ := b.step("POST", "/sessions/pending/"+state.Pairing, `{"code":"12345"}`)
		if status != http.StatusOK || state.Status != pairPaired {
			t.Fatalf("the pairing answered %d %+v", status, state)
		}
		return b.Get(testKey)
	}
	pull := func() (int, []string) {
		t.Helper()
		resp, raw := b.request("POST", "/sessions/"+testKey.String()+"/pull", `{"wait":0}`)
		var answer pullAnswer
		decode(t, raw, &answer)
		var read []string
		for _, item := range answer.Items {
			var word SessionEvent
			var batch WebhookBatch
			decode(t, item.Body, &word)
			decode(t, item.Body, &batch)
			if item.Type == itemBatch && len(batch.Messages) > 0 {
				read = append(read, batch.Messages[0].ExternalID)
			} else if word.Event != "" && word.Event != "profile" && (word.Event != "connected" || word.Extra["device"] != nil) && word.Event != "disconnected" {
				read = append(read, word.Event)
			}
		}
		return resp.StatusCode, read
	}
	told := func(r *receiver) []string {
		took, _ := r.seen()
		return slices.DeleteFunc(took, func(post string) bool {
			return post == "profile" || post == "disconnected" || post == "reconnected"
		})
	}

	first := pair(`"delivery":"pull"`)
	b.deliver(first, messageBatch(beaChat, "read"))
	if err := saveProfileRead(b.ctx, b.store.DB, testKey.String(), beaChat, b.now(), ProfileData{PictureID: "1"}); err != nil {
		t.Fatal(err)
	}

	one := newReceiver(t, takesAll)
	second := pair(fmt.Sprintf(`"webhook_url":%q`, one.at.URL))
	if resp, raw := b.request("GET", "/sessions/"+testKey.String(), ""); !strings.Contains(string(raw), `"delivery":"push"`) {
		t.Errorf("the session answered %d %s", resp.StatusCode, raw)
	}
	if read, _, err := b.store.profileRead(b.ctx, testKey.String(), beaChat); read || err != nil {
		t.Errorf("a new consumer finds a profile it never heard read already (%v)", err)
	}
	if status, read := pull(); status != 200 || !reflect.DeepEqual(read, []string{"connected", "read", "logged_out"}) {
		t.Errorf("the consumer that pulled reads %d %v", status, read)
	}
	b.drain(first)
	if status, _ := pull(); status != http.StatusConflict {
		t.Errorf("a pull of a push session answered %d", status)
	}
	b.deliver(second, messageBatch(beaChat, "posted"))
	eventually(t, "the receiver is told", func() bool { return len(told(one)) >= 2 })
	expectPosts(t, "the first receiver took", told(one), "connected", "posted")

	one.answers(down)
	b.deliver(second, messageBatch(beaChat, "late"))
	two := newReceiver(t, takesAll)
	third := pair(fmt.Sprintf(`"webhook_url":%q`, two.at.URL))
	b.deliver(third, messageBatch(beaChat, "elsewhere"))
	eventually(t, "the other receiver is told", func() bool { return len(told(two)) >= 2 })
	expectPosts(t, "the second receiver took", told(two), "connected", "elsewhere")

	fourth := pair(`"delivery":"pull"`)
	b.deliver(fourth, messageBatch(beaChat, "read again"))
	if status, read := pull(); status != 200 || !reflect.DeepEqual(read, []string{"connected", "read again"}) {
		t.Errorf("the consumer that pulls again reads %d %v", status, read)
	}
	one.answers(takesAll)
	b.owesNothing()
	got := told(one)
	slices.Sort(got[min(2, len(got)):]) // what waited, in whichever order it went
	if !reflect.DeepEqual(got, []string{"connected", "posted", "late", "logged_out"}) || one.word("logged_out").Extra["cause"] != "replaced" {
		t.Errorf("the first receiver took %v", got)
	}
	if got := told(two); !reflect.DeepEqual(got, []string{"connected", "elsewhere", "logged_out"}) {
		t.Errorf("the second receiver took %v", got)
	}
}
