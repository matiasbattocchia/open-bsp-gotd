package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"strconv"
	"time"

	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"golang.org/x/sync/semaphore"
)

// Media are fetched lazily (API.md, Media): an item's file part names a row of
// bridge_stream_media, which keeps where Telegram holds the bytes, and the bridge
// downloads them when the consumer asks, passing them on as they come and keeping
// nothing.
//
// Telegram lets the reference that opens a file expire. A file it was met in a
// message of is asked for again by that message, and the new reference kept for the
// next read.

const (
	// MEDIA_MAX is the largest medium served, what media.max_bytes declares.
	MEDIA_MAX = 50 << 20
	// MEDIA_PART is how much of a file one call asks for: Telegram takes a part whose
	// size divides a megabyte, from an offset that is a multiple of it.
	MEDIA_PART = 512 << 10
	// PICTURE_MAX is the largest profile picture read, whose size nobody says before.
	PICTURE_MAX = 10 << 20
)

// How long a transfer goes on with nothing moving, by who it waits on, as on
// open-bsp-whatsmeow. However long a file takes, one that moves is waited for.
var (
	// STALL is how long Telegram may leave a part of a file unanswered.
	STALL = time.Minute
	// STORAGE_STALL is how long the storage a file is sent from may send nothing of it.
	STORAGE_STALL = 20 * time.Second
	// UPLOAD_STALL is how long a receiver may take nothing of a file it is offered.
	UPLOAD_STALL = 30 * time.Second
	// READ_STALL is how long a consumer may take nothing of a file it asked for.
	READ_STALL = 10 * time.Second
)

// errStalled is a transfer in which nothing moved for as long as it may.
var errStalled = fmt.Errorf("nothing moved for a while: %w", context.DeadlineExceeded)

// watched is ctx for a transfer: it ends, for errStalled, once after passes with no
// call of moved.
func watched(ctx context.Context, after time.Duration) (_ context.Context, moved, done func()) {
	ctx, cancel := context.WithCancelCause(ctx)
	timer := time.AfterFunc(after, func() { cancel(errStalled) })
	return ctx, func() { timer.Reset(after) }, func() {
		timer.Stop()
		cancel(nil)
	}
}

// whyEnded is err, or errStalled when that is what ended ctx.
func whyEnded(ctx context.Context, err error) error {
	if err != nil && errors.Is(context.Cause(ctx), errStalled) {
		return errStalled
	}
	return err
}

// mediumSource is where a medium's bytes are: Telegram's own reference to the
// file, and where the bridge met it, which is what a new reference is asked by
// once Telegram lets the first expire.
type mediumSource struct {
	// document, photo or profile (sourceProfile).
	Kind string `json:"kind"`
	// The file, by Telegram's id, the hash that lets this account ask for it, and
	// its reference, which Telegram lets expire.
	ID            int64  `json:"id"`
	AccessHash    int64  `json:"access_hash,omitempty"`
	FileReference []byte `json:"file_reference,omitempty"`
	DC            int    `json:"dc,omitempty"`
	// Which of a photo's sizes.
	Size string `json:"size,omitempty"`
	// The message that carries it.
	Chat    string `json:"chat,omitempty"`
	Message int    `json:"message,omitempty"`
	// The person or the chat a profile photo is of, and whether its large size is
	// the one.
	Peer string `json:"peer,omitempty"`
	Big  bool   `json:"big,omitempty"`
}

// sourceProfile is the kind of a person's or a chat's picture.
const sourceProfile = "profile"

// errGone is a medium Telegram no longer serves.
var errGone = errors.New("Telegram no longer has this medium")

// location is how a call names the file.
func (s mediumSource) location(ctx context.Context, session *Session) (tg.InputFileLocationClass, error) {
	switch s.Kind {
	case "photo":
		return &tg.InputPhotoFileLocation{ID: s.ID, AccessHash: s.AccessHash, FileReference: s.FileReference, ThumbSize: s.Size}, nil
	case "document":
		return &tg.InputDocumentFileLocation{ID: s.ID, AccessHash: s.AccessHash, FileReference: s.FileReference}, nil
	case sourceProfile:
		peer, err := session.peers.input(ctx, s.Peer)
		if err != nil {
			return nil, err
		}
		return &tg.InputPeerPhotoFileLocation{Peer: peer, PhotoID: s.ID, Big: s.Big}, nil
	}
	return nil, fmt.Errorf("a medium of no kind this bridge names: %q", s.Kind)
}

// download reads a medium part by part.
type download struct {
	m       *Manager
	session *Session
	source  mediumSource
	// Keeps where the file now is, once its reference is renewed; nil keeps nothing.
	renewed func(mediumSource) error
	// Something waits on every part: no wait for Telegram's rate is sat out.
	hurried bool
	offset  int64
	done    bool
}

// next is the file's next part, empty at its end. The first is asked for as any
// call of a consumer's, a long wait refused; once bytes went out, whatever wait
// Telegram asks is sat out.
func (d *download) next(ctx context.Context) ([]byte, error) {
	if d.done {
		return nil, nil
	}
	under := d.m.limited
	if d.offset > 0 && !d.hurried {
		under = d.m.patient
	}
	for tries := 0; ; tries++ {
		api, err := d.session.api()
		if err != nil {
			return nil, err
		}
		where, err := d.source.location(ctx, d.session)
		if err != nil {
			return nil, err
		}
		var answer tg.UploadFileClass
		err = under(ctx, d.session, familyMedia, func(ctx context.Context) (err error) {
			ctx, _, done := watched(ctx, STALL)
			defer done()
			defer func() { err = whyEnded(ctx, err) }()
			answer, err = api.UploadGetFile(ctx, &tg.UploadGetFileRequest{Location: where, Offset: d.offset, Limit: MEDIA_PART})
			return err
		})
		if refused, ok := tgerr.As(err); ok && tries == 0 && d.source.Message != 0 &&
			refused.IsOneOf("FILE_REFERENCE_EXPIRED", "FILE_REFERENCE_EMPTY", "FILE_REFERENCE_INVALID") {
			if d.source, err = d.m.renewSource(ctx, d.session, d.source); err != nil {
				return nil, err
			}
			if d.renewed != nil {
				if err := d.renewed(d.source); err != nil {
					d.m.log.Warn("a medium's new reference is not kept", "session", d.session.key(), "error", err)
				}
			}
			continue
		}
		if err != nil {
			if refused, ok := tgerr.As(err); ok && refused.Code == http.StatusBadRequest {
				return nil, fmt.Errorf("%w: %w", errGone, err)
			}
			return nil, err
		}
		file, ok := answer.(*tg.UploadFile)
		if !ok {
			return nil, fmt.Errorf("Telegram answers a medium with %s", answer.TypeName())
		}
		d.offset += int64(len(file.Bytes))
		d.done = len(file.Bytes) < MEDIA_PART
		return file.Bytes, nil
	}
}

// rest is everything left of the file after the part already read, tooLarge once
// it passes most.
func (d *download) rest(ctx context.Context, part []byte, most int64) ([]byte, error) {
	data := part
	for !d.done {
		if int64(len(data)) > most {
			break
		}
		more, err := d.next(ctx)
		if err != nil {
			return nil, err
		}
		data = append(data, more...)
	}
	if int64(len(data)) > most {
		return nil, tooLarge(len(data))
	}
	return data, nil
}

// DOWNLOAD_LIMIT is how long Telegram may take over a file's parts, all of them, in one
// try of a lane's: one that crawls moves all the while, and would hold up what is behind
// it for as long as it crawls.
var DOWNLOAD_LIMIT = 15 * time.Minute

// errCrawled is a file that did not come within DOWNLOAD_LIMIT.
var errCrawled = fmt.Errorf("it comes too slowly: %w", context.DeadlineExceeded)

// fileReader reads a download as it comes, for a file too large to hold, within
// DOWNLOAD_LIMIT of Telegram's time: what whoever takes it takes is not counted.
type fileReader struct {
	ctx   context.Context
	d     *download
	part  []byte
	spent time.Duration
}

// more reads the next part.
func (r *fileReader) more() (err error) {
	ctx, cancel := context.WithTimeoutCause(r.ctx, DOWNLOAD_LIMIT-r.spent, errCrawled)
	defer cancel()
	begun := time.Now()
	r.part, err = r.d.next(ctx)
	r.spent += time.Since(begun)
	return err
}

func (r *fileReader) Read(into []byte) (int, error) {
	for len(r.part) == 0 {
		if r.d.done {
			return 0, io.EOF
		}
		if err := r.more(); err != nil {
			return 0, err
		}
	}
	n := copy(into, r.part)
	r.part = r.part[n:]
	return n, nil
}

// tooLarge is a medium over what the consumer takes, by what is known of its size.
type tooLarge int64

func (e tooLarge) Error() string { return fmt.Sprintf("the medium is %d bytes or more", int64(e)) }

// renewSource asks for a file's reference again, by the message the bridge met it
// in. A message that is gone, or that carries another file since, is errGone.
func (m *Manager) renewSource(ctx context.Context, session *Session, source mediumSource) (mediumSource, error) {
	r := m.newRun(session, nil, nil)
	found, err := r.messageAt(ctx, messageKey{source.Chat, source.Message})
	if errors.Is(err, errNoMessage) {
		return source, fmt.Errorf("%w: its message was deleted", errGone)
	}
	if err != nil {
		return source, err
	}
	if msg, ok := found.(*tg.Message); ok {
		for _, medium := range r.part(ctx, source.Chat, msg).media {
			if medium.Source.ID == source.ID {
				return medium.Source, nil
			}
		}
	}
	return source, fmt.Errorf("%w: its message carries another since", errGone)
}

// handleMedium answers a medium a stream's item names, by the uri its file part
// (or a profile's picture) carries. It is there until that item is acknowledged;
// after, a 404. One larger than ?max_bytes, or than the bridge serves, is refused
// before anything of it is downloaded.
func (s *Server) handleMedium(w http.ResponseWriter, r *http.Request) {
	ref, id := r.PathValue("session"), r.PathValue("id")
	most := int64(MEDIA_MAX)
	if raw := r.URL.Query().Get("max_bytes"); raw != "" {
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || n < 1 {
			apiError(w, http.StatusBadRequest, "", fmt.Sprintf("max_bytes %q is a number of bytes, 1 or more", raw), nil)
			return
		}
		most = min(most, n)
	}
	manager := s.manager()
	key, _ := parseSessionKey(ref)
	session := manager.Get(key)
	if session == nil {
		if owes, err := manager.stream.Holds(r.Context(), ref); err != nil {
			apiError(w, http.StatusInternalServerError, "", err.Error(), nil)
			return
		} else if !owes {
			s.unknownSession(w, r, ref)
			return
		}
		apiError(w, http.StatusNotFound, "gone", "the session ended, and Telegram serves its media no more", nil)
		return
	}
	medium, err := manager.stream.Medium(r.Context(), ref, id)
	if err != nil {
		apiError(w, http.StatusInternalServerError, "", err.Error(), nil)
		return
	}
	if medium == nil {
		apiError(w, http.StatusNotFound, "gone", "no such medium: its item was read, or dropped past its window", nil)
		return
	}
	if medium.Size > most {
		mediumRefused(w, tooLarge(medium.Size))
		return
	}
	d := &download{m: manager, session: session, source: medium.Source, renewed: func(source mediumSource) error {
		return manager.stream.SetMediumSource(r.Context(), ref, id, source)
	}}
	header := func() {
		w.Header().Set("Content-Type", medium.MimeType)
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if medium.Name != "" {
			w.Header().Set("Content-Disposition", mime.FormatMediaType("attachment", map[string]string{"filename": medium.Name}))
		}
	}
	d.serve(w, r, medium.Size, most, header)
}

// picturesHeld bounds the pictures of more than one part held at once, over every
// session. Files are not held, so nothing waits for them here.
var picturesHeld = semaphore.NewWeighted(4)

// READ_PIECE is how much of a file its reader is given READ_STALL to take.
const READ_PIECE = 64 << 10

// reader is an answer whose reader is let go once it takes nothing for READ_STALL, and
// may ask again: the file is there until its item is acknowledged.
type reader struct {
	http.ResponseWriter
	takes *http.ResponseController
}

func (w reader) Write(p []byte) (written int, err error) {
	for err == nil && written < len(p) {
		_ = w.takes.SetWriteDeadline(time.Now().Add(READ_STALL))
		var n int
		n, err = w.ResponseWriter.Write(p[written:min(written+READ_PIECE, len(p))])
		written += n
	}
	return written, err
}

// serve passes a medium on: whole when it is one part or its size is not known,
// else part by part as it comes. One that fails after bytes went out cuts the
// answer short of its Content-Length, which the consumer sees.
func (d *download) serve(answer http.ResponseWriter, r *http.Request, size, most int64, header func()) {
	w := reader{answer, http.NewResponseController(answer)}
	defer w.takes.SetWriteDeadline(time.Time{}) // it is the connection's, and there may be more on it
	part, err := d.next(r.Context())
	if err == nil && size <= 0 && !d.done { // held whole, to say its size: a few at once
		if err = picturesHeld.Acquire(r.Context(), 1); err == nil {
			defer picturesHeld.Release(1)
			d.hurried, most = true, min(most, PICTURE_MAX)
		}
	}
	if err == nil && (size <= 0 || d.done) {
		if part, err = d.rest(r.Context(), part, most); err == nil {
			size = int64(len(part))
		}
	}
	if err != nil {
		mediumRefused(w, err)
		return
	}
	header()
	w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
	for sent := int64(0); ; {
		if sent += int64(len(part)); sent > size {
			part = part[:int64(len(part))-(sent-size)]
		}
		if _, err := w.Write(part); err != nil {
			return // the consumer hung up
		}
		if d.done || sent >= size {
			if sent < size {
				d.m.log.Warn("a medium came short", "session", d.session.key(), "bytes", sent, "said", size)
				panic(http.ErrAbortHandler)
			}
			return
		}
		if part, err = d.next(r.Context()); err != nil {
			d.m.log.Warn("a medium is cut short", "session", d.session.key(), "bytes", sent, "of", size, "error", err)
			panic(http.ErrAbortHandler)
		}
	}
}

// mediumRefused answers a medium that is not served, by why.
func mediumRefused(w http.ResponseWriter, err error) {
	var large tooLarge
	switch {
	case errors.As(err, &large):
		apiError(w, http.StatusRequestEntityTooLarge, "too_large", err.Error(), map[string]any{"size": int64(large)})
	case errors.Is(err, errGone):
		apiError(w, http.StatusNotFound, "gone", err.Error(), nil)
	default:
		callRefused(w, err)
	}
}
