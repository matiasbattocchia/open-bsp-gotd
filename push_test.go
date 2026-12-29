package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
)

// What a consumer does not take is posted again at once.
func init() {
	DELIVERY_BACKOFF = []time.Duration{2 * time.Millisecond, 10 * time.Millisecond}
}

// consumer is one that is posted to: it keeps each post, and answers what answer says,
// 200 when it is nil.
type consumer struct {
	t      *testing.T
	mu     sync.Mutex
	posts  []posted
	answer func(n int, w http.ResponseWriter, r *http.Request)
	at     *httptest.Server
}

type posted struct {
	to   string
	head http.Header
	body []byte
}

func newConsumer(t *testing.T, answer func(n int, w http.ResponseWriter, r *http.Request)) *consumer {
	t.Helper()
	c := &consumer{t: t, answer: answer}
	c.at = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		c.mu.Lock()
		c.posts = append(c.posts, posted{to: r.Method + " " + r.URL.String(), head: r.Header.Clone(), body: body})
		n := len(c.posts)
		c.mu.Unlock()
		if c.answer != nil {
			c.answer(n, w, r)
		}
	}))
	t.Cleanup(c.at.Close)
	return c
}

// postedTo is a stream posted to url with the most items a post has by default.
func postedTo(url string) posting { return posting{url: url, limit: STREAM_LIMIT} }

func (c *consumer) seen() []posted {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.posts)
}

// heard is what each post carried, an item by its message's id or its word.
func (c *consumer) heard() (posts [][]string) {
	c.t.Helper()
	for _, post := range c.seen() {
		var answer pullAnswer
		decode(c.t, post.body, &answer)
		posts = append(posts, itemsSaid(c.t, answer.Items))
	}
	return posts
}

// hears waits for the posts to carry want, one entry a post, and no more.
func (c *consumer) hears(want ...[]string) {
	c.t.Helper()
	eventually(c.t, fmt.Sprintf("the consumer is posted %v", want), func() bool { return len(c.heard()) >= len(want) })
	if got := c.heard(); !reflect.DeepEqual(got, want) {
		c.t.Fatalf("the consumer is posted %v, not %v", got, want)
	}
}

// itemsSaid is what items say: a message by its id, a word by its event. A profile, and a
// line that drops and comes back, happen when they happen and are left out.
func itemsSaid(t *testing.T, items []StreamItem) []string {
	t.Helper()
	said := []string{}
	for _, item := range items {
		if item.Type == itemBatch {
			var batch WebhookBatch
			decode(t, item.Body, &batch)
			for _, message := range batch.Messages {
				said = append(said, message.ExternalID)
			}
			continue
		}
		var word SessionEvent
		decode(t, item.Body, &word)
		if link := word.Event == wordConnected || word.Event == wordDisconnected; word.Event != "profile" && (!link || word.Extra["device"] != nil) {
			said = append(said, word.Event)
		}
	}
	return said
}

// owesNothing waits for the session's stream to be acknowledged to its end.
func (b *bridge) owesNothing(session *Session) {
	b.t.Helper()
	eventually(b.t, "the stream owes nothing", func() bool {
		holds, err := b.stream.Holds(b.ctx, session.key().String())
		if err != nil {
			b.t.Fatal(err)
		}
		return !holds
	})
}

// external is a message's id as its batch names it.
func external(chat string, id int) string { return externalID(testAddress, chat, id) }

// A stream is the same whoever starts the conversation: what is posted is byte for byte
// what a pull of the same stream answers, to the one address the pairing named, with the
// bridge's bearer and its contract, and a 2xx acknowledges it, the media it names too,
// which were there to fetch until then. Catches a push whose items are not a pull's, and
// a file that is gone before its consumer could have it.
func TestAPushPostsWhatAPullAnswers(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking(testOwner)
	f.holdsFile([]byte("jpeg"), "new")
	b.rule(session, `{"revision": "9f2c41d0", "mode": "all"}`)
	b.hears(session, message(b.withFile(5, inTeam(), 4, "new")))
	b.deliver(session, messageBatch(beaChat, "<&>"))
	if err := b.stream.Say(b.ctx, session, session.word(wordConnected, nil)); err != nil {
		t.Fatal(err)
	}
	path := "/sessions/" + testKey.String()
	_, pulled := b.request("POST", path+"/pull", `{}`)
	file := b.fileIn(session)

	fetched := make(chan string, 1)
	c := newConsumer(t, func(_ int, w http.ResponseWriter, _ *http.Request) {
		_, data := b.request("GET", file, "")
		fetched <- string(data)
		w.WriteHeader(http.StatusAccepted)
	})
	b.pushTo(testKey.String(), postedTo(c.at.URL+"/hook?tenant=7"))
	b.owesNothing(session)

	posts := c.seen()
	if len(posts) != 1 || !bytes.Equal(append(posts[0].body, '\n'), pulled) {
		t.Fatalf("posted %q\npulled %s", posts, pulled)
	}
	if posts[0].to != "POST /hook?tenant=7" {
		t.Errorf("posted as %s", posts[0].to)
	}
	if head := posts[0].head; head.Get("Authorization") != "Bearer t" || head.Get("Bridge-Contract") != "2.4" || head.Get("Content-Type") != "application/json" {
		t.Errorf("posted with %v", head)
	}
	var answer struct {
		Session        string
		FilterRevision string `json:"filter_revision"`
	}
	if decode(t, pulled, &answer); answer.Session != testKey.String() || answer.FilterRevision != "9f2c41d0" {
		t.Errorf("the stream is said to be %+v", answer)
	}
	if got := <-fetched; got != "jpeg" {
		t.Errorf("before its post is answered the file is %q", got)
	}
	if resp, _ := b.request("GET", file, ""); resp.StatusCode != http.StatusNotFound {
		t.Errorf("once its item is taken the file answers %d", resp.StatusCode)
	}
	resp, data := b.request("POST", path+"/pull", `{}`)
	if r := refusalOf(t, resp, data); resp.StatusCode != http.StatusConflict || r.Code != "push_session" {
		t.Errorf("a pull beside the posts answers %d %s", resp.StatusCode, data)
	}
}

// A post is under 16 MB, whatever its items add up to, and an item that is larger goes
// alone: nothing is left behind and the order holds. Catches a post a consumer refuses
// for its size, and is posted again until the window drops all of it.
func TestAPostIsUnder16MB(t *testing.T) {
	if whole := STREAM_BYTES + 1<<16; whole > 16_000_000 { // 100 cursors, and the answer around the items
		t.Errorf("a post may be %d bytes", whole)
	}
	most := STREAM_BYTES
	t.Cleanup(func() { STREAM_BYTES = most })
	STREAM_BYTES = 15_000

	b := newBridge(t)
	session := b.pair(testOwner)
	for id, thousands := range []int{6, 6, 6, 1, 17, 1, 1} {
		batch := messageBatch(beaChat, fmt.Sprint(id))
		batch.Messages[0].Content.Text = strings.Repeat("a", thousands*1000)
		b.deliver(session, batch)
	}
	c := newConsumer(t, nil)
	b.pushTo(testKey.String(), postedTo(c.at.URL))
	c.hears([]string{"0", "1"}, []string{"2", "3"}, []string{"4"}, []string{"5", "6"})
	b.owesNothing(session)
}

// Nothing refuses an item: whatever is no 2xx means later, and the same items are posted
// again from the oldest owed, with what came meanwhile behind them. Catches a 4xx dropping
// what it answers in silence, an item overtaken by the next, and a redirect followed with
// the bearer.
func TestWhateverIsNo2xxIsPostedAgain(t *testing.T) {
	elsewhere := newConsumer(t, nil)
	for _, status := range []int{0, 302, 307, 400, 401, 404, 413, 422, 429, 500, 503} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			b := newBridge(t)
			session := b.pair(testOwner)
			refuse := func(w http.ResponseWriter) {
				if status == 0 { // dies with the post in its hands
					panic(http.ErrAbortHandler)
				}
				w.Header().Set("Location", elsewhere.at.URL)
				w.WriteHeader(status)
			}
			c := newConsumer(t, func(n int, w http.ResponseWriter, _ *http.Request) {
				switch n {
				case 1:
					refuse(w)
				case 2:
					b.deliver(session, messageBatch(teamChat, "second"))
					refuse(w)
				}
			})
			b.deliver(session, messageBatch(beaChat, "first"))
			b.pushTo(testKey.String(), postedTo(c.at.URL))
			c.hears([]string{"first"}, []string{"first"}, []string{"first", "second"})
			b.owesNothing(session)
		})
	}
	if got := elsewhere.heard(); len(got) != 0 {
		t.Errorf("a redirect is followed: %v", got)
	}
}

// A post nobody answers holds back what is behind it in its session, and nothing of
// another's. Catches one consumer that hangs holding up every session, and a post that
// overtakes another.
func TestAPostUnansweredHoldsItsOwnSessionAlone(t *testing.T) {
	b := newBridge(t)
	stuck, other := b.pair(testOwner), b.pair("other")
	release := make(chan struct{})
	hangs := newConsumer(t, func(int, http.ResponseWriter, *http.Request) { <-release })
	answers := newConsumer(t, nil)
	b.pushTo(stuck.key().String(), postedTo(hangs.at.URL))
	b.pushTo(other.key().String(), postedTo(answers.at.URL))

	b.deliver(stuck, messageBatch(beaChat, "one"))
	hangs.hears([]string{"one"})
	b.deliver(stuck, messageBatch(beaChat, "two"))
	b.deliver(other, messageBatch(beaChat, "theirs"))
	answers.hears([]string{"theirs"})
	hangs.hears([]string{"one"})
	close(release)
	hangs.hears([]string{"one"}, []string{"two"})
}

type roundTrip func(*http.Request) (*http.Response, error)

func (do roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return do(r) }

// A stream goes to another address once the post to the old one is over, and what that
// one took on its way out is not the new one's to take. Catches two addresses posted the
// same stream at a time.
func TestAnAddressIsPostedOnceTheOldOnesPostEnds(t *testing.T) {
	before, overtaken := newConsumer(t, nil), make(chan struct{})
	after := newConsumer(t, func(n int, _ http.ResponseWriter, _ *http.Request) {
		if n == 1 {
			close(overtaken)
		}
	})
	pushHTTP.Transport = roundTrip(func(r *http.Request) (*http.Response, error) {
		if r.URL.String() != before.at.URL {
			return http.DefaultTransport.RoundTrip(r)
		}
		resp, err := http.DefaultTransport.RoundTrip(r.WithContext(context.WithoutCancel(r.Context())))
		<-r.Context().Done() // its answer is in as the address changes, and is slow to be read
		select {
		case <-overtaken:
		case <-time.After(200 * time.Millisecond):
		}
		return resp, err
	})
	t.Cleanup(func() { pushHTTP.Transport = nil }) // with the bridge closed
	b := newBridge(t)
	session := b.pair(testOwner)
	b.pushTo(testKey.String(), postedTo(before.at.URL))
	b.deliver(session, messageBatch(beaChat, "one"))
	before.hears([]string{"one"})
	b.pushTo(testKey.String(), postedTo(after.at.URL))
	b.deliver(session, messageBatch(beaChat, "two"))
	after.hears([]string{"two"})
	b.owesNothing(session)
}

// What the window ends is said with a gap in the same stream, whoever reads it. Catches
// an outage that loses messages in silence.
func TestAnItemNobodyTakesInItsWindowIsAGap(t *testing.T) {
	b := newBridge(t)
	session := b.pair(testOwner)
	var takes atomic.Bool
	c := newConsumer(t, func(_ int, w http.ResponseWriter, _ *http.Request) {
		if !takes.Load() {
			w.WriteHeader(http.StatusBadRequest)
		}
	})
	b.deliver(session, messageBatch(beaChat, "old"))
	b.pushTo(testKey.String(), postedTo(c.at.URL))
	eventually(t, "it is posted", func() bool { return len(c.seen()) > 0 })
	b.pass(13 * time.Hour)
	b.stream.sweep(b.ctx)
	takes.Store(true)
	b.owesNothing(session)
	posts := c.heard()
	if last := posts[len(posts)-1]; !reflect.DeepEqual(last, []string{"gap"}) {
		t.Errorf("the last post says %v", last)
	}
}

// A bridge that stops gives up the post under way, which is owed still, and the next one
// posts it, of a session it no longer holds too; what a consumer took is acknowledged, so
// it is not posted twice. Catches a stop that hangs on a consumer, and a restart that
// loses what it cut or repeats what was taken.
func TestWhatIsOwedIsPostedAfterARestart(t *testing.T) {
	b := newBridge(t)
	session := b.pair(testOwner)
	c := newConsumer(t, func(n int, _ http.ResponseWriter, r *http.Request) {
		if n == 2 {
			<-r.Context().Done()
		}
	})
	if err := savePush(b.ctx, b.store.DB, testKey.String(), postedTo(c.at.URL)); err != nil {
		t.Fatal(err)
	}
	resume := func() {
		t.Helper()
		if err := b.startPushes(b.ctx); err != nil {
			t.Fatal(err)
		}
	}
	resume()
	b.deliver(session, messageBatch(beaChat, "taken"))
	c.hears([]string{"taken"})
	b.deliver(session, messageBatch(beaChat, "cut"))
	c.hears([]string{"taken"}, []string{"cut"})
	b.restart(func() {
		if _, err := b.store.DB.Exec(`delete from bridge_sessions`); err != nil {
			t.Fatal(err)
		}
	})
	resume()
	c.hears([]string{"taken"}, []string{"cut"}, []string{"cut"})
	b.owesNothing(session)
}

// What a reader got through is acknowledged though it is gone by the time it says so.
// Catches a bridge that is stopped as a post is taken, and posts it again.
func TestAReaderThatIsGoneAcknowledgesAllTheSame(t *testing.T) {
	b := newBridge(t)
	session := b.pair(testOwner)
	b.deliver(session, messageBatch(beaChat, "taken"))
	gone, leave := context.WithCancel(b.ctx)
	leave()
	_, _ = b.pulled(gone, testKey.String(), b.items(session)[0].Cursor, STREAM_LIMIT, 0)
	if left := b.items(session); len(left) != 0 {
		t.Errorf("still owed: %s", left[0].Body)
	}
}

// Where a stream is posted is kept while something may still come of it: a session that
// feeds it, or an item it owes. Then it is forgotten, and the session is unknown rather
// than one that pushes. Catches a logout nobody hears of, and an address kept for ever.
func TestAStreamPostedToItsEndIsForgotten(t *testing.T) {
	b := newBridge(t)
	session := b.pair(testOwner)
	c := newConsumer(t, func(_ int, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusTeapot) })
	if err := savePush(b.ctx, b.store.DB, testKey.String(), postedTo(c.at.URL)); err != nil {
		t.Fatal(err)
	}
	b.pushTo(testKey.String(), postedTo(c.at.URL))
	pull := func() int {
		t.Helper()
		resp, _ := b.request("POST", "/sessions/"+testKey.String()+"/pull", `{"wait": 0}`)
		return resp.StatusCode
	}
	forgotten := func() bool {
		t.Helper()
		ended, err := b.endPush(b.ctx, testKey.String())
		if err != nil {
			t.Fatal(err)
		}
		return ended
	}
	if forgotten() {
		t.Fatal("forgotten while its session streams")
	}
	b.deliver(session, messageBatch(beaChat, "last"))
	if err := b.forget(b.ctx, session); err != nil {
		t.Fatal(err)
	}
	if forgotten() {
		t.Fatal("forgotten while it owes an item")
	}
	if got := pull(); got != http.StatusConflict {
		t.Errorf("a pull beside the posts of a session that is gone answers %d", got)
	}
	if _, err := b.store.DB.Exec(`delete from bridge_stream`); err != nil {
		t.Fatal(err)
	}
	if !forgotten() {
		t.Fatal("kept with nothing owed and no session")
	}
	if left, err := b.store.Pushes(b.ctx); err != nil || len(left) != 0 {
		t.Errorf("still kept: %v (%v)", left, err)
	}
	if got := pull(); got != http.StatusNotFound {
		t.Errorf("a pull once it owes nothing answers %d", got)
	}
}

// A session's stream is posted from its first word on; paired again, what it owes goes
// where the new pairing says, and its consumer hears no logged_out, since the stream it
// reads goes on. So does what an account's session left, when the account is imported.
// Catches a pairing that leaves what is owed at the old address, and one a restart
// forgets.
func TestAPairingSaysWhereItsStreamIsPosted(t *testing.T) {
	b, f := newWiredBridge(t)
	when(f, func(*tg.AuthLogOutRequest) (bin.Encoder, error) { return &tg.AuthLoggedOut{}, nil })
	pair := func(delivery string) *Session {
		t.Helper()
		f.takesCode("12345", false)
		_, state, _ := b.step("POST", "/sessions", `{"owner":"acme","phone_number":"5491100000100",`+delivery+`}`)
		status, state, _ := b.step("POST", "/sessions/pending/"+state.Pairing, `{"code":"12345"}`)
		if status != http.StatusOK || state.Status != pairPaired {
			t.Fatalf("the pairing answered %d %+v", status, state)
		}
		return b.Get(testKey)
	}
	told := func(c *consumer) []string { return slices.Concat(c.heard()...) }

	refuses := newConsumer(t, func(_ int, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusForbidden) })
	session := pair(fmt.Sprintf(`"limit":1,"webhook_url":%q`, refuses.at.URL+"/in"))
	if got := b.status(); got.Delivery != deliveryPush || got.WebhookURL != refuses.at.URL+"/in" || got.Limit != 1 {
		t.Errorf("a session that pushes says %+v", got)
	}
	b.deliver(session, messageBatch(beaChat, "owed"))
	eventually(t, "the first address is posted the word", func() bool { return slices.Contains(told(refuses), "connected") })

	takes := newConsumer(t, nil)
	session = pair(fmt.Sprintf(`"delivery":"push","webhook_url":%q`, takes.at.URL+"/in"))
	b.owesNothing(session)
	if want := []string{"connected", "owed", "connected"}; !reflect.DeepEqual(told(takes), want) {
		t.Errorf("the second address hears %v, not %v", told(takes), want)
	}
	before := len(refuses.seen())
	b.deliver(session, messageBatch(beaChat, "more"))
	b.owesNothing(session)
	if after := len(refuses.seen()); after != before {
		t.Errorf("the first address is posted still: %d and then %d", before, after)
	}
	if kept, err := b.store.Pushes(b.ctx); err != nil || kept[testKey.String()] != postedTo(takes.at.URL+"/in") {
		t.Errorf("kept for the next start: %v (%v)", kept, err)
	}

	session = pair(`"delivery":"pull"`)
	if got := b.status(); got.Delivery != deliveryPull || got.WebhookURL != "" || got.Limit != 0 {
		t.Errorf("a session that pulls says %+v", got)
	}
	if kept, err := b.store.Pushes(b.ctx); err != nil || len(kept) != 0 {
		t.Errorf("posted still: %v (%v)", kept, err)
	}
	if resp, raw := b.request("DELETE", "/sessions/"+testKey.String()+"?logout=false", ""); resp.StatusCode != http.StatusOK {
		t.Fatalf("its release answered %d %s", resp.StatusCode, raw)
	}
	if got := itemsSaid(t, b.items(session)); !reflect.DeepEqual(got, []string{"connected"}) {
		t.Errorf("pulled after a push: %v", got)
	}

	imported := newConsumer(t, nil)
	if code, body := b.importing(map[string]any{"delivery": "push", "webhook_url": imported.at.URL, "limit": 3,
		"auth": map[string]any{"dc": 2, "auth_key": bytes.Repeat([]byte{7}, 256)}}); code != http.StatusCreated {
		t.Fatalf("the import answered %d %s", code, body)
	}
	if got := b.status(); got.WebhookURL != imported.at.URL || got.Limit != 3 {
		t.Errorf("an imported session says %+v", got)
	}
	b.owesNothing(session)
	if !reflect.DeepEqual(told(imported), []string{"connected"}) {
		t.Errorf("the import's address hears %v", told(imported))
	}
}

// A session that is paired already is delivered another way when its consumer says so, with
// nothing scanned: posted to another address, so many items a post, or pulled. What it owes
// goes that way too, what the call leaves out stays, one that cannot be changes nothing, and
// nothing is said in the stream. Catches items left to an address nobody is at any more, a
// consumer told that its number was logged out, and a post too large for it.
func TestASessionIsDeliveredAnotherWay(t *testing.T) {
	b := newBridge(t)
	session := b.pair(testOwner)
	path := "/sessions/" + testKey.String()
	says := func(body, want string) {
		t.Helper()
		resp, data := b.request("PATCH", path, body)
		var status SessionStatus
		if resp.StatusCode == http.StatusOK {
			decode(t, data, &status)
		}
		if got := fmt.Sprintf("%d %s %s %d %d", resp.StatusCode, status.Delivery, status.WebhookURL, status.Limit, status.WindowHours); got != want {
			t.Errorf("%s answers %q, not %q (%s)", body, got, want, data)
		}
	}
	refuses := newConsumer(t, func(_ int, w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusForbidden) })
	takes := newConsumer(t, nil)
	for _, id := range []string{"1", "2", "3"} {
		b.deliver(session, messageBatch(beaChat, id))
	}

	says(`{"window_hours":72}`, "200 pull  0 72")
	for _, body := range []string{`{"webhook_url":"https://consumer.example"}`, `{"limit":1}`, `{"delivery":"push"}`, `{"delivery":"push","webhook_url":"/in"}`} {
		says(body, "400   0 0")
	}
	says(`{"delivery":"push","webhook_url":"`+refuses.at.URL+`","limit":1}`, "200 push "+refuses.at.URL+" 1 72")
	eventually(t, "it is posted", func() bool { return len(refuses.seen()) > 0 })
	if got := refuses.heard()[0]; !slices.Equal(got, []string{"1"}) {
		t.Errorf("one item a post is %v", got)
	}
	says(`{"webhook_url":"`+takes.at.URL+`"}`, "200 push "+takes.at.URL+" 1 72")
	b.owesNothing(session)
	takes.hears([]string{"1"}, []string{"2"}, []string{"3"})
	if resp, _ := b.request("POST", path+"/pull", `{"wait":0}`); resp.StatusCode != http.StatusConflict {
		t.Errorf("a pull beside the posts answers %d", resp.StatusCode)
	}

	for body, want := range map[string]string{
		`{"delivery":"pull","limit":3}`:                         "400   0 0",
		`{"delivery":"pull","webhook_url":"https://c.example"}`: "400   0 0",
		`{"delivery":"post"}`:                                   "400   0 0",
		`{"webhook_url":"ftp://c.example","limit":3}`:           "400   0 0",
		`{"limit":3,"window_hours":1000}`:                       "422   0 0",
	} {
		says(body, want)
	}
	says(`{}`, "200 push "+takes.at.URL+" 1 72")
	says(`{"limit":500}`, "200 push "+takes.at.URL+" 100 72")
	says(`{"limit":0}`, "200 push "+takes.at.URL+" 20 72")
	says(`{"limit":2}`, "200 push "+takes.at.URL+" 2 72")
	b.restart()
	session = b.Get(testKey)
	says(`{}`, "200 push "+takes.at.URL+" 2 72")
	b.pushTo(testKey.String(), posting{}) // nothing is posted while the three land
	for _, id := range []string{"4", "5", "6"} {
		b.deliver(session, messageBatch(beaChat, id))
	}
	if err := b.startPushes(b.ctx); err != nil {
		t.Fatal(err)
	}
	b.owesNothing(session)
	takes.hears([]string{"1"}, []string{"2"}, []string{"3"}, []string{"4", "5"}, []string{"6"})

	says(`{"delivery":"pull"}`, "200 pull  0 72")
	b.deliver(session, messageBatch(beaChat, "7"))
	if got := itemsSaid(t, b.items(session)); !slices.Equal(got, []string{"7"}) || len(takes.seen()) != 5 {
		t.Errorf("pulled after its posts: %v, with %d posts", got, len(takes.seen()))
	}
}

// How a session is delivered is asked at its pairing: posted, to the address named there,
// unless it asks to pull. Catches a session that nobody is posted and nobody pulls.
func TestAPairingNamesItsConsumer(t *testing.T) {
	b := newBridge(t)
	for body, want := range map[string]int{
		`{"owner":"a","delivery":"pull","limit":1}`:                                       400,
		`{"owner":"a","phone_number":"x","webhook_url":"https://c.example","limit":1000}`: 200,
		`{"owner":"a"}`:                                                             400,
		`{"owner":"a","delivery":"push"}`:                                           400,
		`{"owner":"a","webhook_url":"consumer/in"}`:                                 400,
		`{"owner":"a","webhook_url":"/in"}`:                                         400,
		`{"owner":"a","webhook_url":"ftp://consumer.example"}`:                      400,
		`{"owner":"a","delivery":"pull","webhook_url":"https://consumer.example"}`:  400,
		`{"owner":"a","delivery":"post","webhook_url":"https://consumer.example"}`:  400,
		`{"owner":"a","phone_number":"x","webhook_url":"https://consumer.example"}`: 200,
		`{"owner":"a","phone_number":"x","delivery":"pull"}`:                        200,
	} {
		if resp, raw := b.request("POST", "/sessions", body); resp.StatusCode != want {
			t.Errorf("%s answered %d %s", body, resp.StatusCode, raw)
		}
	}
}
