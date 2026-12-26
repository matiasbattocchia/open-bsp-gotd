package main

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

// hurry makes transfers stall, and files wait for room, in no time.
func hurry(t *testing.T) {
	stall, room := STALL, ROOM_WAIT
	STALL, ROOM_WAIT = 3*time.Second, 50*time.Millisecond
	t.Cleanup(func() { STALL, ROOM_WAIT = stall, room })
}

func aFile(chat string) string {
	return saying(chat, `{"type":"file","kind":"document","file":{"mime_type":"application/pdf","name":"a.pdf"}}`)
}

// A file's link opens it to whoever reads the link: it is in no answer, no log and no
// kept answer, whatever is wrong with it. Catches a signed address in a log everybody
// reads.
func TestAFilesLinkIsSaidNowhere(t *testing.T) {
	hurry(t)
	b := newBridge(t)
	session, _ := b.talking("acme")
	b.met(session)
	var log bytes.Buffer
	var writing sync.Mutex
	server := NewServer(b.cfg, slog.New(slog.NewTextHandler(lockedWriter{&writing, &log}, nil)))
	server.hold(b.Manager)
	at := httptest.NewServer(server.routes())
	defer at.Close()

	refuses := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/hangs") {
			<-r.Context().Done()
			return
		}
		w.WriteHeader(http.StatusForbidden)
	}))
	defer refuses.Close()
	away := httptest.NewServer(http.NotFoundHandler())
	away.Close()
	for i, link := range []string{
		refuses.URL + "/f?sig=SECRET", refuses.URL + "/hangs?sig=SECRET", away.URL + "/f?sig=SECRET",
		"ftp://files/f?sig=SECRET", "media/f?sig=SECRET", "http://a b/f?sig=SECRET", "http://[::1/f?sig=SECRET",
	} {
		req, _ := http.NewRequest("POST", at.URL+"/sessions/"+testKey.String()+"/dispatch", strings.NewReader(withLink(aFile(teamChat), link)))
		req.Header.Set("Authorization", "Bearer t")
		req.Header.Set("Idempotency-Key", fmt.Sprint("k", i))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		var body bytes.Buffer
		body.ReadFrom(resp.Body)
		resp.Body.Close()
		if resp.StatusCode < 400 || strings.Contains(body.String(), "SECRET") {
			t.Errorf("%s answers %d %s", link, resp.StatusCode, body.String())
		}
	}
	writing.Lock()
	defer writing.Unlock()
	if !strings.Contains(log.String(), "a dispatch is refused") || strings.Contains(log.String(), "SECRET") {
		t.Errorf("the log says %s", log.String())
	}
	var kept int
	if err := b.store.DB.QueryRow(`select count(*) from bridge_dispatches where answer like '%SECRET%'`).Scan(&kept); err != nil || kept != 0 {
		t.Errorf("%d answers kept say it: %v", kept, err)
	}
}

type lockedWriter struct {
	mu *sync.Mutex
	to *bytes.Buffer
}

func (w lockedWriter) Write(b []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.to.Write(b)
}

// A storage that sends nothing more is let go, however the fetch began, and so is its
// caller's; one that is slow is waited for. What a storage says of a file's size is
// believed when it is too large, and nothing of it is read; one that says nothing is read
// to the limit. Catches a key that answers
// in_flight for ever.
func TestAStorageThatHangsDoesNotHoldTheDispatch(t *testing.T) {
	hurry(t)
	b := newBridge(t)
	b.patience = 20 * STALL
	session, f := b.talking("acme")
	b.met(session)
	f.takes(b, 70)
	f.takesFiles()
	var unsaid atomic.Int64 // what /unsaid sent
	storage := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		say := func(n int) { w.Write(bytes.Repeat([]byte("x"), n)); w.(http.Flusher).Flush() }
		switch r.URL.Path {
		case "/large":
			w.Header().Set("Content-Length", fmt.Sprint(FILE_MAX+1))
			w.(http.Flusher).Flush()
		case "/halfway":
			w.Header().Set("Content-Length", "10")
			say(5)
		case "/slow":
			for range 5 {
				time.Sleep(STALL / 4)
				say(1)
			}
			return
		case "/unsaid":
			for unsaid.Store(0); r.Context().Err() == nil && unsaid.Load() < 3*FILE_MAX/2; unsaid.Add(MEDIA_PART) {
				say(MEDIA_PART)
			}
			return
		}
		<-r.Context().Done()
	}))
	defer storage.Close()
	send := func(path string) dispatched {
		return b.dispatch(session, "k"+path, withLink(aFile(teamChat), storage.URL+path))
	}
	for path, want := range map[string]int{"/silent": 503, "/halfway": 503, "/large": 422, "/unsaid": 422, "/slow": 200} {
		if answer := send(path); answer.code != want {
			t.Errorf("%s answers %d %s", path, answer.code, answer.raw)
		}
	}
	if again := send("/silent"); again.Code == "in_flight" {
		t.Errorf("its key answers %s", again.raw)
	}
	if read := unsaid.Load(); read > FILE_MAX+16<<20 { // what the sockets hold on the way is no more
		t.Errorf("of a file of no said size %d bytes are read", read)
	}
	hold, err := b.sendRoom.take(b.ctx, session, LARGE_ROOM)
	if err != nil {
		t.Error("the room they took is not given back")
	} else {
		hold()
	}
}

// The files being sent fit in memory: past it one waits, for a while, and is refused as
// not sent. A small one never waits for a large one, a file read off the stream waits
// for none, and nothing is taken for a storage that has yet to answer. Catches a process
// killed by twenty documents, and one file that holds up every session.
func TestFilesBeingSentFitInMemory(t *testing.T) {
	hurry(t)
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	f.takes(b, 70)
	f.takesFiles()
	data := bytes.Repeat([]byte("0123456789abcdef"), MEDIA_PART/16*2)
	f.holdsFile(data, "new")
	b.hears(session, message(b.withFile(5, inTeam(), len(data), "new")))
	file := b.fileIn(session)
	storage := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		size := 1000
		if r.URL.Path == "/large" {
			size = SMALL_FILE + 1
		}
		w.Write(make([]byte, size))
	}))
	defer storage.Close()

	other := b.register(sessionRow{key: sessionKey{owner: "other", address: testAddress}, delivery: deliveryPull})
	one, err := b.sendRoom.take(b.ctx, other, FILE_MAX)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.sendRoom.take(b.ctx, other, FILE_MAX); err == nil {
		t.Error("an account has two large files at once")
	}
	if answer := b.dispatch(session, "", withLink(aFile(teamChat), storage.URL+"/large")); answer.code != 200 {
		t.Errorf("a large file beside another's answers %d %s", answer.code, answer.raw)
	}
	one()
	all, err := b.sendRoom.take(b.ctx, other, LARGE_ROOM)
	if err != nil {
		t.Fatal(err)
	}
	if answer := b.dispatch(session, "", withLink(aFile(teamChat), storage.URL+"/large")); answer.code != 503 {
		t.Errorf("a large file with no room answers %d %s", answer.code, answer.raw)
	}
	if answer := b.dispatch(session, "", withLink(aFile(teamChat), storage.URL+"/small")); answer.code != 200 {
		t.Errorf("a small file beside large ones answers %d %s", answer.code, answer.raw)
	}
	if resp, got := b.request("GET", file, ""); resp.StatusCode != 200 || !bytes.Equal(got, data) {
		t.Errorf("a file read answers %d, %d bytes", resp.StatusCode, len(got))
	}
	all()

	waits, let := make(chan struct{}, 1), make(chan struct{})
	silent := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { waits <- struct{}{}; <-let }))
	defer silent.Close()
	defer close(let)
	ctx, hangUp := context.WithCancel(b.ctx)
	go func() {
		req, _ := http.NewRequestWithContext(ctx, "POST", b.server.URL+"/sessions/"+testKey.String()+"/dispatch",
			strings.NewReader(withLink(aFile(teamChat), silent.URL)))
		req.Header.Set("Authorization", "Bearer t")
		if resp, err := http.DefaultClient.Do(req); err == nil {
			resp.Body.Close()
		}
	}()
	<-waits
	if !b.sendRoom.small.TryAcquire(SMALL_ROOM) || !b.sendRoom.large.TryAcquire(LARGE_ROOM) {
		t.Error("a file takes room before its storage answers")
	}
	hangUp()
}

// A part of a file Telegram never answers is let go, for whoever reads it to try again.
// Catches a read that never ends.
func TestAPartThatNeverComesIsLetGo(t *testing.T) {
	hurry(t)
	b := newBridge(t)
	session, f := b.talking("acme")
	let := make(chan struct{})
	t.Cleanup(func() { close(let) })
	when(f, func(*tg.UploadGetFileRequest) (bin.Encoder, error) { <-let; return nil, tgerr.New(500, "LATE") })
	b.hears(session, message(b.withFile(5, inTeam(), 4, "new")))
	if resp, body := b.request("GET", b.fileIn(session), ""); resp.StatusCode != 503 {
		t.Errorf("it answers %d %s", resp.StatusCode, body)
	}
}

// offsets are the parts Telegram was asked for, each by its place in the file.
func (f *fakeTelegram) offsets() (parts []int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, req := range f.asked {
		if part, ok := req.(*tg.UploadGetFileRequest); ok {
			parts = append(parts, part.Offset/MEDIA_PART)
		}
	}
	return parts
}

// A file its receiver would not take is kept a part at a time, and one cut halfway goes
// on from the part it was at: a flood costs no part twice. A picture, whose size nobody
// says, crosses whole however many parts it has. Nothing is left of either once it is
// handed over. Catches a large file that never crosses for a rate it keeps hitting.
func TestAFileIsKeptAPartAtATime(t *testing.T) {
	b := newBridge(t)
	r := newReceiver(t, down)
	session, f := b.pushing(r)
	b.limits.now = b.now
	data := bytes.Repeat([]byte("0123456789abcdef"), MEDIA_PART/16*2+5)
	f.holdsFile(data, "new")
	hands, reads := f.answers["upload.getFile"], 0
	f.answers["upload.getFile"] = func(req bin.Object, key string) (bin.Encoder, error) {
		if reads++; reads == 6 { // the second time the last part is asked for
			return nil, tgerr.New(420, "FLOOD_WAIT_60")
		}
		return hands(req, key)
	}
	b.hears(session, message(b.withFile(5, inTeam(), len(data), "new")))
	eventually(t, "it is read, and read again until the flood", func() bool { return b.limits.flooded(session.Address, familyMedia) > 0 })
	b.pass(2 * time.Minute)
	eventually(t, "the rest is read", func() bool { return len(f.offsets()) == 7 })
	r.answers(takesAll)
	b.owesNothing()
	if got := f.offsets(); !slices.Equal(got, []int64{0, 1, 2, 0, 1, 2, 2}) {
		t.Errorf("Telegram is asked for the parts %v", got)
	}
	if file := r.batch(external(teamChat, 5)).Messages[0].Content.File; file == nil || file.URI != fmt.Sprintf("internal://media/%d/plan.pdf", len(data)) {
		t.Errorf("the file is named %+v", file)
	}

	when(f, func(req *tg.UploadGetFileRequest) (bin.Encoder, error) {
		return &tg.UploadFile{Type: &tg.StorageFileJpeg{}, Bytes: data[req.Offset:min(int(req.Offset)+MEDIA_PART, len(data))]}, nil
	})
	picture := StreamMedium{ID: randomID(), MimeType: "image/jpeg", Name: "5001.jpg", Source: mediumSource{Kind: sourceProfile, ID: 900, Peer: beaChat}}
	b.met(session)
	b.deliver(session, WebhookBatch{Contacts: []WebhookContact{{Address: beaChat, Extra: map[string]any{"profile": ProfileData{Picture: picture.uri()}}}}}, picture)
	b.owesNothing()
	if posted := r.bodies["contact:"+beaChat]; !strings.Contains(posted, fmt.Sprintf("internal://media/%d/5001.jpg", len(data))) {
		t.Errorf("the picture is posted as %s", posted)
	}
	var parts int
	if err := b.store.DB.QueryRow(`select count(*) from bridge_outbox_parts`).Scan(&parts); err != nil || parts != 0 {
		t.Errorf("%d parts are left: %v", parts, err)
	}
}

// A picture of many parts is read whole. Catches one cut at a part's edge.
func TestAPictureOfManyPartsIsReadWhole(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.met(session)
	data := bytes.Repeat([]byte("0123456789abcdef"), MEDIA_PART/16+5)
	when(f, func(req *tg.UploadGetFileRequest) (bin.Encoder, error) {
		return &tg.UploadFile{Type: &tg.StorageFileJpeg{}, Bytes: data[req.Offset:min(int(req.Offset)+MEDIA_PART, len(data))]}, nil
	})
	when(f, func(*tg.UsersGetUsersRequest) (bin.Encoder, error) {
		user := *bea
		user.SetPhoto(&tg.UserProfilePhoto{PhotoID: 900, DCID: 2})
		return &tg.UserClassVector{Elems: []tg.UserClass{&user}}, nil
	})
	resp, got := b.request("GET", "/sessions/"+testKey.String()+"/people/"+beaChat+"/picture", "")
	if resp.StatusCode != 200 || !bytes.Equal(got, data) {
		t.Errorf("it answers %d, %d bytes", resp.StatusCode, len(got))
	}
}
