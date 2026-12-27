package main

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"net"
	"net/http"
	"testing"
	"time"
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
