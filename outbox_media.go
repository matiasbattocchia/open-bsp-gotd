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
// Bytes are kept in the store only while the receiver cannot take them
// (bridge_outbox_media.data), so that an outage does not read the same file from
// Telegram again at every try. One over MEDIA_MAX is held nowhere: it crosses as it is
// read, and is tried that once.

// owedMedium is a medium a row names and its receiver has yet to be handed. Data is nil
// while its bytes are still Telegram's alone.
type owedMedium struct {
	StreamMedium
	folder string
	data   []byte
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

// handOver reads a medium from Telegram, unless an earlier try did, uploads it, and
// answers the receiver's uri.
func (o *Outbox) handOver(session string, receiver *OpenBSP, medium owedMedium) (string, error) {
	ctx, cancel := context.WithTimeout(o.life, transferTimeout(medium.Size))
	defer cancel()
	upload := Medium{
		Session: session, Folder: medium.folder, Name: medium.Name, MimeType: medium.MimeType,
		Body: bytes.NewReader(medium.data), Size: int64(len(medium.data)),
	}
	fresh := medium.data == nil
	large := medium.Size > MEDIA_MAX
	if fresh {
		file, err := o.open(ctx, session, medium.StreamMedium)
		if err != nil {
			return "", &mediumError{medium: medium, unread: true, err: err}
		}
		if large {
			upload.Body, upload.Size = file, medium.Size
		} else {
			data, err := io.ReadAll(io.LimitReader(file, MEDIA_MAX+1))
			if err == nil && len(data) > MEDIA_MAX {
				err = tooLarge(len(data))
			}
			if err != nil {
				return "", &mediumError{medium: medium, unread: true, err: err}
			}
			medium.data = data
			upload.Body, upload.Size = bytes.NewReader(data), int64(len(data))
		}
	}
	uri, err := receiver.Upload(o.life, upload)
	if err == nil {
		return uri, nil
	}
	if fresh && !large && deliveryVerdict(err) != refused {
		if _, keepErr := o.db.ExecContext(o.life, `
			update bridge_outbox_media set data = $1 where id = $2`, medium.data, medium.ID); keepErr != nil {
			o.log.Warn("a medium its receiver could not take is not kept, and is read again", "session", session, "error", keepErr)
		}
	}
	return "", &mediumError{medium: medium, once: large, err: err}
}

// mediaOf are the media of a row its receiver has yet to be handed.
func (o *Outbox) mediaOf(row int64) ([]owedMedium, error) {
	rows, err := o.db.QueryContext(o.life, `
		select id, folder, mime_type, name, size, source, data from bridge_outbox_media where item = $1 order by id`, row)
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
		if err := rows.Scan(&medium.ID, &medium.folder, &medium.MimeType, &medium.Name, &medium.Size, &source, &medium.data); err != nil {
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
		_, err := tx.ExecContext(o.life, `delete from bridge_outbox_media where id = $1`, medium.ID)
		return err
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
	for i := range batch.Messages {
		message := &batch.Messages[i]
		if !names(message.Content.File) {
			continue
		}
		message.Content = mediaPlaceholder(message.Content, *message.Content.File)
		if message.Status == nil {
			message.Status = map[string]any{}
		}
		message.Status["errors"] = []string{lost.Error()}
	}
	for i := range batch.Edits {
		if names(batch.Edits[i].File) {
			batch.Edits[i].File.URI = ""
		}
	}
	return json.Marshal(batch)
}

// downloadVerdict reads why Telegram did not hand a medium over, as a receiver's answer
// is read (deliveryVerdict): gone for good, or not the size it said; out of reach for now,
// with the session's link down or its account flooded; or anything else, which is given
// FILE_WINDOW.
func downloadVerdict(err error) verdict {
	var (
		large   tooLarge
		limited *rateLimited
		network net.Error
	)
	switch {
	case errors.Is(err, errGone), errors.As(err, &large):
		return refused
	case errors.Is(err, errNotConnected), errors.Is(err, errKeysUnavailable), errors.As(err, &limited),
		errors.Is(err, context.DeadlineExceeded), errors.As(err, &network):
		return unreachable
	}
	return faulted
}

// openMedium opens a push session's medium, for its receiver (Outbox.open). A session the
// bridge holds no more has none: Telegram serves them to its account alone.
func (m *Manager) openMedium(ctx context.Context, key string, medium StreamMedium) (io.Reader, error) {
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
	d := &download{m: m, session: session, source: medium.Source}
	part, err := d.next(ctx)
	if err != nil {
		return nil, err
	}
	return &fileReader{ctx: ctx, d: d, part: part}, nil
}
