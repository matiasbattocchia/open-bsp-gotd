package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync/atomic"
)

// A push session's media cross to its receiver before the row that names them, since
// the uri a row carries is the receiver's to give. A row is written naming them by a uri
// of the bridge's own (`media/<id>`), and its lane reads each from Telegram, uploads it,
// and writes the receiver's uri into the row before it posts it.
//
// Telegram's files are otherwise fetched only when a consumer asks. A push session's
// receiver has nobody to ask, and one written for open-bsp-whatsmeow waits for a file it
// can open, so the bridge asks for it, as that bridge does: every medium of an item it
// posts, and nothing of a chat the rule refuses, since no item names it.
//
// A file crosses as it is read, a part at a time, and is never held whole: however many
// sessions hand over however many files, none waits for room, and none takes the process
// down. One its receiver read and did not take is kept in the store from its next try on
// (bridge_outbox_parts), so that an outage does not read the same file from Telegram
// again at every one. One over MEDIA_MAX is kept nowhere, and is tried that once; one over
// POSTED_MAX is not asked for at all, and its message says so in its place.

// POSTED_MAX is the largest file a receiver is posted, open-bsp-whatsmeow's limit.
const POSTED_MAX = 100 << 20

// owedMedium is a medium a row names and its receiver has yet to be handed. Keep is one
// whose bytes go through the store.
type owedMedium struct {
	StreamMedium
	folder string
	keep   bool
}

// folder is where a receiver files the medium: a profile's picture in one of its own.
func (m StreamMedium) folder() string {
	if m.Source.Kind == sourceProfile {
		return pictureFolder
	}
	return ""
}

// keptPrefix begins the uri of a medium the bridge has, and not a receiver.
const keptPrefix = "media/"

// isKept answers whether uri names a medium the bridge has, and not one a receiver
// holds.
func isKept(uri string) bool {
	id, named := strings.CutPrefix(uri, keptPrefix)
	return named && len(id) == 16 && strings.Trim(id, "0123456789abcdef") == ""
}

// mediumError is a row's medium its receiver does not have: unread when Telegram did not
// hand it over, else because the receiver did not take it. Once is one that is not tried
// again, whatever went wrong.
type mediumError struct {
	medium owedMedium
	unread bool
	once   bool
	err    error
}

// Error is why its message carries no file, in the message's own status.
func (e *mediumError) Error() string {
	if e.unread {
		return "download media: " + e.err.Error()
	}
	return "store media: " + e.err.Error()
}

func (e *mediumError) Unwrap() error { return e.err }

// post sends row where it goes: the media it names first, each settled in the store as
// the receiver takes it, so that none is uploaded twice however often the row is tried,
// and then the row.
func (o *Outbox) post(session string, row *outboxRow) error {
	receiver := o.openbsp.at(row.webhookURL)
	media, err := o.mediaOf(row.id)
	if err != nil {
		return err
	}
	for _, medium := range media {
		uri, err := o.handOver(session, receiver, medium)
		if err != nil {
			return err
		}
		if err := o.settle(session, row, medium, uri, renamed(row.payload, medium.ID, uri)); err != nil {
			return err
		}
	}
	return receiver.postJSON(o.life, row.path(), row.payload)
}

// handOver uploads a medium as Telegram hands it over, or as the store kept it, and
// answers the receiver's uri.
func (o *Outbox) handOver(session string, receiver *OpenBSP, medium owedMedium) (string, error) {
	ctx, cancel := context.WithCancel(o.life)
	defer cancel()
	large := medium.Size > MEDIA_MAX
	if medium.Size > POSTED_MAX {
		return "", &mediumError{medium: medium, unread: true, err: tooLarge(medium.Size)}
	}
	file, err := o.reading(ctx, session, &medium)
	if err != nil {
		return "", &mediumError{medium: medium, unread: true, err: err}
	}
	uri, err := receiver.Upload(ctx, Medium{
		Session: session, Folder: medium.folder, Name: medium.Name, MimeType: medium.MimeType, Body: file, Size: medium.Size,
	})
	if err == nil {
		return uri, nil
	}
	lost := &mediumError{medium: medium, once: large, err: err}
	if unread, _ := file.err.Load().(error); unread != nil {
		lost.unread, lost.err = true, unread
	}
	if file.taken.Load() > 0 && !medium.keep && !large && deliveryVerdict(lost) != refused {
		if keepErr := o.throughStore(medium.ID, medium.Size); keepErr != nil {
			o.log.Warn("a medium that did not cross is read from Telegram again whole", "session", session, "error", keepErr)
		}
	}
	return "", lost
}

// measured reads a medium of so many bytes, no more, and remembers what went wrong with
// the reading, which whoever takes the bytes would report as its own. A request may read
// its body a moment after it is answered.
type measured struct {
	from  io.Reader
	size  int64
	taken atomic.Int64
	err   atomic.Value
}

func (r *measured) Read(into []byte) (int, error) {
	taken := r.taken.Load()
	if taken == r.size {
		return 0, io.EOF
	}
	n, err := r.from.Read(into[:min(int64(len(into)), r.size-taken)])
	taken = r.taken.Add(int64(n))
	if err == io.EOF && taken < r.size {
		err = fmt.Errorf("it came %d bytes long, and is said to be %d: %w", taken, r.size, io.ErrUnexpectedEOF)
	}
	if err != nil && err != io.EOF {
		r.err.CompareAndSwap(nil, error(&readError{err}))
	}
	return n, err
}

// readError is one type for whatever goes wrong with a read.
type readError struct{ error }

func (e *readError) Unwrap() error { return e.error }

// reading opens a medium to upload: straight from Telegram, or through the store once it
// is to be kept. One whose size nobody says, a profile's picture, is measured first: it
// is one part almost always, and is kept when it is more.
func (o *Outbox) reading(ctx context.Context, session string, medium *owedMedium) (*measured, error) {
	if medium.keep {
		return o.readingKept(ctx, session, medium)
	}
	file, err := o.open(ctx, session, medium.StreamMedium, 0)
	if err != nil {
		return nil, err
	}
	if medium.Size > 0 {
		return &measured{from: file, size: medium.Size}, nil
	}
	part := make([]byte, MEDIA_PART)
	n, err := io.ReadFull(file, part)
	if err == io.EOF || err == io.ErrUnexpectedEOF { // whole
		medium.Size = int64(n)
		return &measured{from: bytes.NewReader(part[:n]), size: medium.Size}, nil
	}
	if err != nil {
		return nil, err
	}
	if err := o.throughStore(medium.ID, 0); err != nil {
		return nil, err
	}
	medium.keep = true
	return o.readingKept(ctx, session, medium)
}

// throughStore has a medium's bytes go through the store from here on, size what it weighs, 0
// when nobody says.
func (o *Outbox) throughStore(id string, size int64) error {
	_, err := o.db.ExecContext(o.life, `update bridge_outbox_media set keep = true, size = $1 where id = $2`, size, id)
	return err
}

// readingKept opens a medium the store keeps, once all of it is there: what is missing is
// read from Telegram from where an earlier try left it.
func (o *Outbox) readingKept(ctx context.Context, session string, medium *owedMedium) (*measured, error) {
	var parts, have int64
	if err := o.db.QueryRowContext(o.life, `
		select count(*), coalesce(sum(length(data)), 0) from bridge_outbox_parts where medium = $1`, medium.ID).Scan(&parts, &have); err != nil {
		return nil, err
	}
	if have == 0 || have != medium.Size {
		most := medium.Size
		if most == 0 {
			most = PICTURE_MAX
		}
		file, err := o.open(ctx, session, medium.StreamMedium, have)
		if err != nil {
			return nil, err
		}
		for part, whole := make([]byte, MEDIA_PART), false; !whole; parts++ {
			n, err := io.ReadFull(file, part)
			if whole = err == io.EOF || err == io.ErrUnexpectedEOF; err != nil && !whole {
				return nil, err
			}
			if n == 0 {
				break
			}
			if have += int64(n); have > most {
				return nil, tooLarge(have)
			}
			if _, err := o.db.ExecContext(o.life, `
				insert into bridge_outbox_parts (medium, n, data) values ($1, $2, $3)`, medium.ID, parts, part[:n]); err != nil {
				return nil, err
			}
		}
		if medium.Size == 0 {
			medium.Size = have
			if err := o.throughStore(medium.ID, have); err != nil {
				return nil, err
			}
		}
	}
	return &measured{from: &keptReader{ctx: ctx, o: o, medium: medium.ID}, size: medium.Size}, nil
}

// keptReader reads a medium out of the store, a part at a time.
type keptReader struct {
	ctx    context.Context
	o      *Outbox
	medium string
	n      int
	part   []byte
}

func (r *keptReader) Read(into []byte) (int, error) {
	if len(r.part) == 0 {
		err := r.o.db.QueryRowContext(r.ctx, `
			select data from bridge_outbox_parts where medium = $1 and n = $2`, r.medium, r.n).Scan(&r.part)
		if errors.Is(err, sql.ErrNoRows) {
			return 0, io.EOF
		}
		if err != nil {
			return 0, err
		}
		r.n++
	}
	n := copy(into, r.part)
	r.part = r.part[n:]
	return n, nil
}

// mediaOf are the media of a row its receiver has yet to be handed.
func (o *Outbox) mediaOf(row int64) ([]owedMedium, error) {
	rows, err := o.db.QueryContext(o.life, `
		select id, folder, mime_type, name, size, source, keep from bridge_outbox_media where item = $1 order by id`, row)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var media []owedMedium
	for rows.Next() {
		var (
			medium owedMedium
			source string
		)
		if err := rows.Scan(&medium.ID, &medium.folder, &medium.MimeType, &medium.Name, &medium.Size, &source, &medium.keep); err != nil {
			return nil, err
		}
		if err := json.Unmarshal([]byte(source), &medium.Source); err != nil {
			return nil, fmt.Errorf("medium %s: %w", medium.ID, err)
		}
		media = append(media, medium)
	}
	return media, rows.Err()
}

// goWithout settles a medium its receiver will never have: its row goes on, the message
// that named it saying why it carries no file, an edit's file with no uri, a profile with
// no picture.
func (o *Outbox) goWithout(session string, row *outboxRow, lost *mediumError) error {
	payload := row.payload
	if lost.medium.folder != pictureFolder {
		var err error
		if payload, err = withPlaceholder(payload, lost); err != nil {
			return err
		}
	}
	return o.settle(session, row, lost.medium, "", renamed(payload, lost.medium.ID, ""))
}

// settle writes what became of a medium row names, at once: payload, which names it by
// the receiver's uri from now on, or not at all; the picture its profile's next read is
// told of; and its own row gone.
func (o *Outbox) settle(session string, row *outboxRow, medium owedMedium, uri string, payload []byte) error {
	if err := o.inTx(func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(o.life, `update bridge_outbox set payload = $1 where id = $2`, string(payload), row.id); err != nil {
			return err
		}
		if medium.folder == pictureFolder {
			if _, err := tx.ExecContext(o.life, `
				update bridge_profiles set picture = $1 where session = $2 and picture = $3`,
				uri, session, medium.uri()); err != nil {
				return err
			}
		}
		for _, table := range []string{`bridge_outbox_parts where medium`, `bridge_outbox_media where id`} {
			if _, err := tx.ExecContext(o.life, `delete from `+table+` = $1`, medium.ID); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return err
	}
	row.payload = payload
	return nil
}

// renamed is payload with uri wherever it names the bridge's medium id: a JSON string of
// its own, which no text a person wrote is by chance, the id being random.
func renamed(payload []byte, id, uri string) []byte {
	quoted, _ := json.Marshal(uri) // a string always marshals
	return bytes.ReplaceAll(payload, []byte(`"`+keptPrefix+id+`"`), quoted)
}

// withPlaceholder is a batch whose message that named the lost medium carries a
// media_placeholder in its place, and all else it said, the reason in its status. An
// edit keeps its text and says what its file was, with no uri.
func withPlaceholder(payload []byte, lost *mediumError) ([]byte, error) {
	var batch WebhookBatch
	if err := json.Unmarshal(payload, &batch); err != nil {
		return nil, err
	}
	names := func(file *FilePayload) bool { return file != nil && file.URI == lost.medium.uri() }
	inside := func(document *RichDocument) (named bool) {
		document.files(func(file *FilePayload) {
			if names(file) {
				file.URI, named = "", true
			}
		})
		return named
	}
	for i := range batch.Messages {
		message := &batch.Messages[i]
		named := inside(message.Content.Rich)
		if names(message.Content.File) {
			message.Content = mediaPlaceholder(message.Content, *message.Content.File)
		} else if !named {
			continue
		}
		if message.Status == nil {
			message.Status = map[string]any{}
		}
		message.Status["errors"] = []string{lost.Error()}
	}
	for i := range batch.Edits {
		if inside(batch.Edits[i].Rich); names(batch.Edits[i].File) {
			batch.Edits[i].File.URI = ""
		}
	}
	return json.Marshal(batch)
}

// downloadVerdict reads why Telegram did not hand a medium over, as a receiver's answer
// is read (deliveryVerdict): gone for good, or not the size it said; out of reach for now,
// with the session's link down or its account flooded; or anything else, a file that
// stopped coming or comes too slowly among it, which is tried again on FILE_RETRY.
func downloadVerdict(err error) verdict {
	var (
		large   tooLarge
		limited *rateLimited
		network net.Error
	)
	switch {
	case errors.Is(err, errGone), errors.As(err, &large):
		return refused
	case errors.Is(err, errStalled), errors.Is(err, errCrawled):
		return faulted
	case errors.Is(err, errNotConnected), errors.Is(err, errKeysUnavailable), errors.As(err, &limited),
		errors.Is(err, context.DeadlineExceeded), errors.As(err, &network):
		return unreachable
	}
	return faulted
}

// openMedium opens a push session's medium for its receiver, from a part on (Outbox.open).
// A session the bridge holds no more has none: Telegram serves them to its account alone.
func (m *Manager) openMedium(ctx context.Context, key string, medium StreamMedium, from int64) (io.Reader, error) {
	parsed, _ := parseSessionKey(key)
	session := m.Get(parsed)
	if session == nil {
		terms, err := m.stream.terms(ctx, key)
		switch {
		case err != nil:
			return nil, err
		case terms.held:
			return nil, errNotConnected
		}
		return nil, fmt.Errorf("%w: its session ended", errGone)
	}
	// a receiver at the other end of it waits out no rate of Telegram's
	file := &fileReader{ctx: ctx, d: &download{m: m, session: session, source: medium.Source, offset: from, hurried: true}}
	return file, file.more()
}
