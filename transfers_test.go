package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

// stallsIn has whoever ends a transfer wait for it as long as d, and no more.
func stallsIn(t *testing.T, patience *time.Duration, d time.Duration) {
	was := *patience
	*patience = d
	t.Cleanup(func() { *patience = was })
}

// heavy is a file no socket holds on its way.
func heavy() []byte { return bytes.Repeat([]byte("0123456789abcdef"), 1<<20) }

// getting asks for path over a connection that holds next to nothing unread.
func (b *bridge) getting(path string) *http.Response {
	b.t.Helper()
	conn, err := loopbackOnly(b.ctx, "tcp", b.server.Listener.Addr().String())
	if err != nil {
		b.t.Fatal(err)
	}
	b.t.Cleanup(func() { conn.Close() })
	req, _ := http.NewRequest("GET", b.server.URL+path, nil)
	req.Header.Set("Authorization", "Bearer t")
	if err := errors.Join(conn.(*net.TCPConn).SetReadBuffer(64<<10), req.Write(conn)); err != nil {
		b.t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), req)
	if err != nil {
		b.t.Fatal(err)
	}
	return resp
}

// A reader that takes nothing of its file is let go, and may ask for it again; one that
// is slow, and takes longer than that over the whole, has all of it. Catches a file held
// open by a consumer that went away, and a slow one that never gets a large file.
func TestAReaderThatTakesNothingIsLetGo(t *testing.T) {
	stallsIn(t, &READ_STALL, 2*time.Second)
	b := newBridge(t)
	session, f := b.talking("acme")
	data := heavy()
	f.holdsFile(data, "new")
	b.hears(session, message(b.withFile(5, inTeam(), len(data), "new")))
	path := b.fileIn(session)

	gone := b.getting(path)
	eventually(t, "nothing more is read for it", func() bool {
		read := f.count("upload.getFile")
		time.Sleep(READ_STALL / 4)
		return read > 0 && f.count("upload.getFile") == read
	})
	time.Sleep(3 * READ_STALL / 2)
	if got, err := io.ReadAll(gone.Body); err == nil || len(got) >= len(data) {
		t.Errorf("a reader that took nothing is sent %d bytes: %v", len(got), err)
	}

	slow := b.getting(path)
	begun, got := time.Now(), 0
	for piece := make([]byte, len(data)/12); ; {
		n, err := io.ReadFull(slow.Body, piece)
		got += n
		if err == io.EOF || err == io.ErrUnexpectedEOF && got == len(data) {
			break
		}
		if err != nil {
			t.Fatalf("a slow reader is cut off after %d bytes and %s: %v", got, time.Since(begun), err)
		}
		time.Sleep(READ_STALL / 8)
	}
	if took := time.Since(begun); got != len(data) || took < READ_STALL {
		t.Errorf("a slow reader has %d bytes in %s", got, took)
	}
}

// deaf is a receiver that takes a file's first bytes and no more until it hears, counting
// the files it is offered. It takes everything else.
func deaf(t *testing.T, offered *atomic.Int64) (*httptest.Server, func()) {
	heard := make(chan struct{})
	at := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/media") {
			return
		}
		offered.Add(1)
		select {
		case <-heard:
		case <-r.Context().Done():
			return
		}
		io.Copy(io.Discard, r.Body)
		json.NewEncoder(w).Encode(map[string]string{"uri": "internal://media/1"})
	}))
	t.Cleanup(at.Close)
	return at, func() { close(heard) }
}

// A receiver that takes nothing of a file is let go, and offered it again as in any
// outage, however many times: its message waits for the file. Catches a lane that waits
// on one post for good, and a file given up for a receiver that was away.
func TestAReceiverThatTakesNothingIsOfferedTheFileAgain(t *testing.T) {
	stallsIn(t, &UPLOAD_STALL, 300*time.Millisecond)
	b := newBridge(t)
	var offered atomic.Int64
	at, hears := deaf(t, &offered)
	session, f := b.pushing(&receiver{at: at})
	data := heavy()
	f.holdsFile(data, "new")
	b.hears(session, message(b.withFile(5, inTeam(), len(data), "new")))
	eventually(t, "it is offered again and again", func() bool { return int(offered.Load()) > len(FILE_RETRY)+2 })
	if rows, media := b.outboxed(); rows != 1 || media != 1 {
		t.Errorf("%d rows and %d media are owed", rows, media)
	}
	hears()
	b.owesNothing()
}

// What Telegram takes over a part, and a receiver to answer for a file it has whole, are
// not the receiver's silence. Catches a file never handed over because its data center,
// or the receiver's storage, is slow.
func TestAReceiverIsNotLetGoForSomebodyElse(t *testing.T) {
	stallsIn(t, &UPLOAD_STALL, 300*time.Millisecond)
	b := newBridge(t)
	r := newReceiver(t, func(post string) int {
		if strings.HasPrefix(post, "media:") {
			time.Sleep(3 * UPLOAD_STALL)
		}
		return http.StatusOK
	})
	session, f := b.pushing(r)
	data := bytes.Repeat([]byte("0123456789abcdef"), MEDIA_PART/16+3)
	f.holdsFile(data, "new")
	hands := f.answers["upload.getFile"]
	f.answers["upload.getFile"] = func(req bin.Object, key string) (bin.Encoder, error) {
		time.Sleep(3 * UPLOAD_STALL)
		return hands(req, key)
	}
	b.hears(session, message(b.withFile(5, inTeam(), len(data), "new")))
	b.owesNothing()
	_, asked := r.seen()
	if n := len(slices.DeleteFunc(slices.Clone(asked), func(post string) bool { return post != "media:01234567" })); n != 1 {
		t.Errorf("the file is offered %d times: %v", n, asked)
	}
	if parts := f.offsets(); !slices.Equal(parts, []int64{0, 1}) { // it crossed at its first try
		t.Errorf("Telegram is asked for the parts %v", parts)
	}
	if file := r.batch(external(teamChat, 5)).Messages[0].Content.File; file == nil || file.URI != fmt.Sprintf("internal://media/%d/plan.pdf", len(data)) {
		t.Errorf("the file is named %+v", file)
	}
	for size, want := range map[int64]time.Duration{0: 30 * time.Second, 4_000_000: 70 * time.Second, POSTED_MAX: 5 * time.Minute} {
		if got := answerWithin(size); got != want {
			t.Errorf("a receiver has %s to answer for %d bytes, not %s", got, size, want)
		}
	}
}

// A file Telegram leaves unanswered is asked for five times, and one too large to post
// not once: the message goes without it, and says why. Catches words that wait half a day
// for a file nobody will have.
func TestAMessageDoesNotWaitForAFileThatNeverComes(t *testing.T) {
	stallsIn(t, &STALL, 50*time.Millisecond)
	for _, tc := range []struct {
		name string
		size int
		asks int
		why  string
	}{
		{"unanswered", 4, len(FILE_RETRY) + 1, "download media: nothing moved for a while"},
		{"over what is posted", POSTED_MAX + 1, 0, "download media: the medium is 104857601 bytes or more"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newBridge(t)
			r := newReceiver(t, takesAll)
			session, f := b.pushing(r)
			let := make(chan struct{})
			t.Cleanup(func() { close(let) })
			when(f, func(*tg.UploadGetFileRequest) (bin.Encoder, error) { <-let; return nil, tgerr.New(500, "LATE") })
			b.hears(session, message(b.withFile(5, inTeam(), tc.size, "new")))
			b.owesNothing()
			line := r.batch(external(teamChat, 5)).Messages[0]
			if line.Content.Kind != "media_placeholder" || line.Content.Text != "a file" || !strings.Contains(fmt.Sprint(line.Status["errors"]), tc.why) {
				t.Errorf("the message is %s", jsonOf(t, line))
			}
			if asks := f.count("upload.getFile"); asks != tc.asks {
				t.Errorf("Telegram is asked %d times", asks)
			}
		})
	}
}

// Between its tries at a file Telegram fails to hand over a lane goes on with the rest,
// for as long as the wait says. Catches a data center's bad quarter of an hour that costs
// every message its file.
func TestAFileThatFailsIsAskedForLater(t *testing.T) {
	retry := FILE_RETRY
	FILE_RETRY = []time.Duration{time.Millisecond, time.Hour}
	t.Cleanup(func() { FILE_RETRY = retry })
	b := newBridge(t)
	r := newReceiver(t, takesAll)
	session, f := b.pushing(r)
	when(f, func(*tg.UploadGetFileRequest) (bin.Encoder, error) { return nil, tgerr.New(500, "INTERNAL") })
	b.hears(session, message(b.withFile(5, inTeam(), 4, "new")))
	eventually(t, "it is asked for twice", func() bool { return f.count("upload.getFile") == 2 })
	b.hears(session, message(b.wrote(6, inTeam(), bea.ID, "hi")))
	eventually(t, "the other message goes by", func() bool { took, _ := r.seen(); return slices.Contains(took, external(teamChat, 6)) })
	time.Sleep(100 * time.Millisecond)
	if asks := f.count("upload.getFile"); asks != 2 {
		t.Errorf("Telegram is asked %d times", asks)
	}
	if rows, media := b.outboxed(); rows != 1 || media != 1 {
		t.Errorf("%d rows and %d media are owed", rows, media)
	}
}

// A file that crawls is let go at a limit, and the next try goes on from the part it was
// at. Catches a lane held for hours by a file that moves all the while, and one that is
// begun again each time and never ends.
func TestAFileThatCrawlsHoldsNoLane(t *testing.T) {
	stallsIn(t, &DOWNLOAD_LIMIT, 500*time.Millisecond)
	b := newBridge(t)
	r := newReceiver(t, takesAll)
	session, f := b.pushing(r)
	data := bytes.Repeat([]byte("0123456789abcdef"), MEDIA_PART/16*7+3)
	f.holdsFile(data, "new")
	hands := f.answers["upload.getFile"]
	f.answers["upload.getFile"] = func(req bin.Object, key string) (bin.Encoder, error) {
		time.Sleep(150 * time.Millisecond)
		return hands(req, key)
	}
	b.hears(session, message(b.withFile(5, inTeam(), len(data), "new")))
	b.owesNothing()
	if file := r.batch(external(teamChat, 5)).Messages[0].Content.File; file == nil || file.URI != fmt.Sprintf("internal://media/%d/plan.pdf", len(data)) {
		t.Errorf("the file is named %+v", file)
	}
	begins, last := 0, int64(-1)
	for _, part := range f.offsets() {
		if part < last {
			begins++
		}
		last = part
	}
	if begins != 1 { // what crossed at first went to the receiver alone
		t.Errorf("the file is begun %d times more: %v", begins, f.offsets())
	}
}
