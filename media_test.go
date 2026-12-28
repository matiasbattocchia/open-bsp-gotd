package main

import (
	"bytes"
	"io"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

// holdsFile makes the fake serve a file by its reference, part by part.
func (f *fakeTelegram) holdsFile(data []byte, reference string) {
	when(f, func(req *tg.UploadGetFileRequest) (bin.Encoder, error) {
		if at, ok := req.Location.(*tg.InputDocumentFileLocation); !ok || string(at.FileReference) != reference {
			return nil, tgerr.New(400, "FILE_REFERENCE_EXPIRED")
		}
		if req.Limit != MEDIA_PART || req.Offset%MEDIA_PART != 0 {
			return nil, tgerr.New(400, "LIMIT_INVALID")
		}
		from := min(int(req.Offset), len(data))
		return &tg.UploadFile{Type: &tg.StorageFileUnknown{}, Bytes: data[from:min(from+req.Limit, len(data))]}, nil
	})
}

func (b *bridge) withFile(id int, chat tg.PeerClass, size int, reference string) *tg.Message {
	msg := b.wrote(id, chat, bea.ID, "a file")
	media := &tg.MessageMediaDocument{}
	media.SetDocument(&tg.Document{
		ID: 31, AccessHash: 3, FileReference: []byte(reference), MimeType: "application/pdf", Size: int64(size), DCID: 2,
		Attributes: []tg.DocumentAttributeClass{&tg.DocumentAttributeFilename{FileName: "plan.pdf"}},
	})
	msg.SetMedia(media)
	return msg
}

// fileIn is the path of the one file the session's stream names.
func (b *bridge) fileIn(session *Session) string {
	b.t.Helper()
	for _, batch := range b.batches(session) {
		for _, line := range batch.Messages {
			return "/sessions/" + session.key().String() + "/" + line.Content.File.URI
		}
	}
	b.t.Fatal("the stream names no file")
	return ""
}

// A medium is Telegram's bytes, passed on when they are asked for, until the item
// that names it is read. A reference Telegram let expire is asked for again by the
// message, and the new one kept; a medium over what the consumer takes is refused
// before a byte of it is fetched. Catches a file cut at a part's edge, one lost for
// a stale reference, and one kept after it was read.
func TestAMediumIsServedUntilItsItemIsRead(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	data := bytes.Repeat([]byte("0123456789abcdef"), MEDIA_PART/16*2+100)
	f.holdsFile(data, "new")
	users, chats := everybody()
	when(f, func(*tg.MessagesGetMessagesRequest) (bin.Encoder, error) {
		return &tg.MessagesMessages{Messages: []tg.MessageClass{b.withFile(5, inTeam(), len(data), "new")}, Users: users, Chats: chats}, nil
	})
	b.hears(session, message(b.withFile(5, inTeam(), len(data), "old")))
	path := b.fileIn(session)

	if resp, body := b.request("GET", path+"?max_bytes=1000", ""); resp.StatusCode != 413 || f.count("upload.getFile") != 0 ||
		!strings.Contains(string(body), `"size":1050176`) {
		t.Errorf("a medium too large answered %d %s after %d reads", resp.StatusCode, body, f.count("upload.getFile"))
	}
	resp, got := b.request("GET", path, "")
	if resp.StatusCode != 200 || !bytes.Equal(got, data) || resp.Header.Get("Content-Type") != "application/pdf" ||
		!strings.Contains(resp.Header.Get("Content-Disposition"), "plan.pdf") {
		t.Fatalf("the medium answered %d, %d bytes, %v", resp.StatusCode, len(got), resp.Header)
	}
	if n := f.count("messages.getMessages"); n != 1 {
		t.Errorf("its reference was asked for %d times", n)
	}
	if _, again := b.request("GET", path, ""); !bytes.Equal(again, data) || f.count("messages.getMessages") != 1 {
		t.Errorf("read again it is %d bytes, its reference asked %d times", len(again), f.count("messages.getMessages"))
	}

	when(f, func(*tg.UploadGetFileRequest) (bin.Encoder, error) { return nil, tgerr.New(420, "FLOOD_WAIT_30") })
	if resp, body := b.request("GET", path, ""); resp.StatusCode != 429 || resp.Header.Get("Retry-After") != "30" {
		t.Errorf("a flood answered %d %s", resp.StatusCode, body)
	}
	b.drain(session)
	if resp, body := b.request("GET", path, ""); resp.StatusCode != 404 || !strings.Contains(string(body), `"gone"`) {
		t.Errorf("once read it answered %d %s", resp.StatusCode, body)
	}
}

// A file's type and name are its sender's to write, and what no header carries goes in
// none: the file is answered as bytes nobody knows, or with no name, and its message says
// both all the same. Catches an answer that a consumer's client refuses whole for one
// header, so that a stranger's file is never fetched.
func TestAFilesTypeAndNameNeverBreakItsAnswer(t *testing.T) {
	const unknown = "application/octet-stream"
	b := newBridge(t)
	session, f := b.talking("acme")
	f.holdsFile([]byte("data"), "new")
	for i, c := range []struct{ mimeType, name, typed, named string }{
		{"audio/ogg; codecs=opus", "nota.ogg", "audio/ogg; codecs=opus", "attachment; filename=nota.ogg"},
		{"application/pdf; name=\"\x01\"", "año.pdf", unknown, "attachment; filename*=utf-8''a%C3%B1o.pdf"},
		{"text/plain\r\nX-Stray: 1", "a\r\nX-Stray: 1.txt", unknown, ""},
		{"text/pla\u00f1n", "a\x7f.txt", unknown, ""},
		{"pdf", strings.Repeat("a", 255), unknown, "attachment; filename=" + strings.Repeat("a", 255)},
		{"text/" + strings.Repeat("a", 251), strings.Repeat("a", 256), unknown, ""},
		{"", "", unknown, ""},
	} {
		msg := b.withFile(5+i, inTeam(), 4, "new")
		document := msg.Media.(*tg.MessageMediaDocument).Document.(*tg.Document)
		document.MimeType = c.mimeType
		document.Attributes = []tg.DocumentAttributeClass{&tg.DocumentAttributeFilename{FileName: c.name}}
		b.hears(session, message(msg))
		resp, data := b.request("GET", b.fileIn(session), "")
		typed, named := resp.Header.Get("Content-Type"), resp.Header.Get("Content-Disposition")
		if resp.StatusCode != http.StatusOK || string(data) != "data" || typed != c.typed || named != c.named || resp.Header.Get("X-Stray") != "" {
			t.Errorf("a file of type %.40q named %.40q answers %d %q, %.60q %.60q", c.mimeType, c.name, resp.StatusCode, data, typed, named)
		}
		if said := b.says(session); len(said.Messages) != 1 || said.Messages[0].Content.File.MimeType != c.mimeType || said.Messages[0].Content.File.Name != c.name {
			t.Errorf("a file of type %.40q named %.40q is told as %.300s", c.mimeType, c.name, jsonOf(t, said))
		}
	}
}

// A medium whose message is gone is gone; one cut short is seen to be. Catches half
// a file taken for a whole one.
func TestAMediumThatFailsIsNotTakenForWhole(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.hears(session, message(b.withFile(5, inTeam(), MEDIA_PART*2, "old")))
	path := b.fileIn(session)

	when(f, func(req *tg.UploadGetFileRequest) (bin.Encoder, error) {
		if req.Offset > 0 {
			return nil, tgerr.New(500, "INTERNAL")
		}
		return &tg.UploadFile{Type: &tg.StorageFileUnknown{}, Bytes: make([]byte, MEDIA_PART)}, nil
	})
	req, _ := http.NewRequest("GET", b.server.URL+path, nil)
	req.Header.Set("Authorization", "Bearer t")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(resp.Body); err == nil {
		t.Error("half a file reads as a whole one")
	}
	resp.Body.Close()

	f.holdsFile(nil, "new")
	when(f, func(*tg.MessagesGetMessagesRequest) (bin.Encoder, error) {
		return &tg.MessagesMessages{Messages: []tg.MessageClass{&tg.MessageEmpty{ID: 5}}}, nil
	})
	if resp, body := b.request("GET", path, ""); resp.StatusCode != 404 || !strings.Contains(string(body), `"gone"`) {
		t.Errorf("a deleted message's medium answered %d %s", resp.StatusCode, body)
	}
}

// takesFiles makes the fake take whatever is uploaded to it.
func (f *fakeTelegram) takesFiles() {
	when(f, func(*tg.UploadSaveFilePartRequest) (bin.Encoder, error) { return &tg.BoolTrue{}, nil })
	when(f, func(*tg.UploadSaveBigFilePartRequest) (bin.Encoder, error) { return &tg.BoolTrue{}, nil })
}

// withLink is a dispatch whose file is fetched from an address.
func withLink(body, address string) string {
	return strings.TrimSuffix(body, "}") + `,"media_url":` + strconv.Quote(address) + `}`
}
