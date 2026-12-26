package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/gotd/td/telegram/uploader"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"golang.org/x/sync/semaphore"
)

// A file a dispatch sends: fetched from the consumer's media_url, uploaded to
// Telegram, and sent as what its kind says it is: a photo, a sticker, a sound, a
// voice note, a video, or a file.

const (
	// PHOTO_MAX is the largest image Telegram takes as a photo; a larger one goes as
	// a file.
	PHOTO_MAX = 10 * 1000 * 1000
	// FILE_MAX is the largest file sent, WhatsApp's limit for a document: the bridge
	// holds it while it is sent.
	FILE_MAX = 100 * 1000 * 1000
	// SMALL_FILE is the largest file that waits for room among the small ones.
	SMALL_FILE = 8 << 20
	// SMALL_ROOM and LARGE_ROOM are what the files being sent at once may weigh, over
	// every session, small and large ones apart: 256 MB between them.
	SMALL_ROOM = 64 << 20
	LARGE_ROOM = 192 << 20
)

// ROOM_WAIT is how long a file waits for room before it is refused, to be sent again.
var ROOM_WAIT = 30 * time.Second

// sendRoom is the memory the files being sent take. A file is held whole, since what
// Telegram's apps show it by is read out of it, so all that are held at once are
// bounded. Each kind waits in turn: a small file never waits for a large one, and a large
// one is not passed over for ever by those that fit. An account has one large file at a
// time, so that one Telegram makes slow leaves room for the others'.
type sendRoom struct {
	small, large *semaphore.Weighted
}

func newSendRoom() *sendRoom {
	return &sendRoom{small: semaphore.NewWeighted(SMALL_ROOM), large: semaphore.NewWeighted(LARGE_ROOM)}
}

// take waits until size bytes fit, and answers what gives their room back, which may be
// called twice.
func (r *sendRoom) take(ctx context.Context, session *Session, size int64) (release func(), err error) {
	waiting, cancel := context.WithTimeout(ctx, ROOM_WAIT)
	defer cancel()
	var held []func()
	hold := func(room *semaphore.Weighted, weight int64) {
		if err == nil {
			if err = room.Acquire(waiting, weight); err == nil {
				held = append(held, func() { room.Release(weight) })
			}
		}
	}
	if size <= SMALL_FILE {
		hold(r.small, size)
	} else {
		hold(session.largeFile, 1)
		hold(r.large, size)
	}
	var once sync.Once
	release = func() {
		once.Do(func() {
			for _, give := range held {
				give()
			}
		})
	}
	if err != nil {
		release()
		return nil, unavailable("the files being sent leave no room for this one")
	}
	return release, nil
}

// file sends a file.
func (o *sending) file(ctx context.Context) (sent, error) {
	file, kind := o.content.File, o.content.Kind
	switch {
	case file == nil:
		return sent{}, invalid("file part without file payload")
	case o.mediaURL == "":
		return sent{}, invalid("file part without media_url")
	case file.Size > FILE_MAX:
		return sent{}, invalid("file too large: %d bytes (limit %d)", file.Size, FILE_MAX)
	}
	switch kind {
	case "image", "video", "audio", "sticker", "document":
	default:
		return sent{}, invalid("unsupported file kind %q", kind)
	}
	// a rate Telegram has already set is said before anything is fetched
	if err := o.m.limited(ctx, o.session, familyMedia, func(context.Context) error { return nil }); err != nil {
		return sent{}, err
	}
	data, release, err := o.fetch(ctx)
	if err != nil {
		return sent{}, err
	}
	defer release()
	out := outgoingFile{FilePayload: *file, kind: kind, data: data}
	if out.MimeType == "" {
		out.MimeType = http.DetectContentType(data)
	}
	media, err := o.upload(ctx, out)
	if err != nil {
		return sent{}, err
	}
	_, photo := media.(*tg.InputMediaUploadedPhoto)
	if !photo {
		data, out.data = nil, nil
		release() // Telegram has it
	}
	done, err := o.media(ctx, media)
	if photo && tgerr.Is(err,
		"PHOTO_INVALID_DIMENSIONS", "PHOTO_EXT_INVALID", "PHOTO_INVALID", "PHOTO_SAVE_FILE_INVALID", "IMAGE_PROCESS_FAILED") {
		// an image Telegram does not take for a photo is still the file it is
		out.kind = "document"
		if media, err = o.upload(ctx, out); err != nil {
			return sent{}, err
		}
		return o.media(ctx, media)
	}
	return done, err
}

// receiverOf is where a session's items are posted, "" for one that pulls.
func (m *Manager) receiverOf(session *Session) string {
	if session.pulls() {
		return ""
	}
	return m.outbox.openbsp.at(session.WebhookURL).Base()
}

// mediaAddress is where a dispatch's file is fetched from. A relative media_url is the
// receiver's, whose session it is, at base. What is wrong with one is said without the
// address (withoutLink).
func mediaAddress(base, raw string) (string, error) {
	at, err := url.Parse(raw)
	if err != nil {
		return "", invalid("media_url: %v", withoutLink(err))
	}
	if !at.IsAbs() {
		receiver, err := url.Parse(base)
		if base == "" || err != nil {
			return "", invalid("media_url is relative, and a session that pulls has no receiver to resolve it against")
		}
		at = receiver.ResolveReference(at)
	}
	if at.Scheme != "https" && at.Scheme != "http" {
		return "", invalid("media_url is no http address")
	}
	return at.String(), nil
}

// withoutLink is err without the address it quotes. A link is signed: whoever reads it in
// an answer or a log could open the file.
func withoutLink(err error) error {
	var quoting *url.Error
	for errors.As(err, &quoting) {
		err = quoting.Err
	}
	return err
}

// fetch downloads the dispatch's file, within FILE_MAX whatever anybody said of its
// size, and answers what gives back the room it takes. The room is asked for once the
// storage answers, never while waiting for it, and the storage has STORAGE_STALL to send
// some more.
func (o *sending) fetch(ctx context.Context) (data []byte, release func(), err error) {
	from, err := mediaAddress(o.m.receiverOf(o.session), o.mediaURL)
	if err != nil {
		return nil, nil, err
	}
	fetching, moved, done := watched(ctx, STORAGE_STALL)
	defer done()
	req, err := http.NewRequestWithContext(fetching, http.MethodGet, from, nil)
	if err != nil {
		return nil, nil, invalid("media_url: %v", withoutLink(err))
	}
	req.Header.Set("Accept-Encoding", "identity") // so that it says the file's own size
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, nil, unavailable("fetch media: %v", withoutLink(whyEnded(fetching, err)))
	}
	defer resp.Body.Close()
	size := resp.ContentLength
	switch {
	case resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests:
		return nil, nil, unavailable("fetch media: storage responded %d", resp.StatusCode)
	case resp.StatusCode >= 300: // a file storage no longer has, or never had, stays missing
		return nil, nil, invalid("fetch media: storage responded %d", resp.StatusCode)
	case size > FILE_MAX:
		return nil, nil, invalid("file too large: %d bytes (limit %d)", size, FILE_MAX)
	case size == 0:
		return nil, nil, invalid("an empty file: Telegram takes none")
	case size < 0:
		size = FILE_MAX
	}
	give, err := o.m.sendRoom.take(ctx, o.session, size)
	if err != nil {
		return nil, nil, err
	}
	defer func() {
		if err != nil {
			give()
		}
	}()
	moved()
	var file bytes.Buffer
	file.Grow(int(size) + bytes.MinRead) // all of it now: a buffer that grows holds it twice
	_, err = file.ReadFrom(io.LimitReader(moving{resp.Body, moved}, FILE_MAX+1))
	switch {
	case err != nil:
		return nil, nil, unavailable("read media: %v", withoutLink(whyEnded(fetching, err)))
	case file.Len() > FILE_MAX:
		return nil, nil, invalid("file too large: more than %d bytes", FILE_MAX)
	case file.Len() == 0:
		return nil, nil, invalid("an empty file: Telegram takes none")
	}
	return file.Bytes(), give, nil
}

// outgoingFile is a file on its way out.
type outgoingFile struct {
	FilePayload
	kind string
	data []byte
}

// upload sends a file's bytes to Telegram, and answers the medium to send. A failed
// upload is worth another go: nothing was said to anybody.
func (o *sending) upload(ctx context.Context, file outgoingFile) (tg.InputMediaClass, error) {
	name := file.name()
	var held tg.InputFileClass
	if err := o.m.limited(ctx, o.session, familyMedia, func(ctx context.Context) (err error) {
		ctx, moved, done := watched(ctx, STALL)
		defer done()
		held, err = uploader.NewUploader(o.api).WithProgress(uploaded(moved)).FromBytes(ctx, name, file.data)
		return whyEnded(ctx, err)
	}); err != nil {
		if refusedForGood(err) {
			return nil, unavailable("upload to Telegram: %v", err)
		}
		return nil, err
	}
	return file.media(held), nil
}

// uploaded is called at each part Telegram took.
type uploaded func()

func (moved uploaded) Chunk(context.Context, uploader.ProgressState) error {
	moved()
	return nil
}

// name is what the file is called: its own name, or one its kind and type give.
func (f outgoingFile) name() string {
	if name := path.Base(strings.ReplaceAll(f.FilePayload.Name, `\`, "/")); name != "." && name != "/" {
		return name
	}
	kind, _, _ := mime.ParseMediaType(f.MimeType)
	extension := map[string]string{
		"image/jpeg": ".jpg", "image/png": ".png", "image/webp": ".webp", "image/gif": ".gif",
		"video/mp4": ".mp4", "video/quicktime": ".mov", "video/webm": ".webm",
		"audio/ogg": ".ogg", "audio/mpeg": ".mp3", "audio/mp4": ".m4a", "application/pdf": ".pdf",
	}[kind]
	if extension == "" {
		if known, err := mime.ExtensionsByType(kind); err == nil && len(known) > 0 {
			extension = known[0]
		}
	}
	return f.kind + extension
}

// media is the file as Telegram takes it, by its kind.
func (f outgoingFile) media(held tg.InputFileClass) tg.InputMediaClass {
	kind, _, _ := mime.ParseMediaType(f.MimeType)
	document := &tg.InputMediaUploadedDocument{
		File: held, MimeType: f.MimeType,
		Attributes: []tg.DocumentAttributeClass{&tg.DocumentAttributeFilename{FileName: f.name()}},
	}
	with := func(attribute tg.DocumentAttributeClass) {
		document.Attributes = append(document.Attributes, attribute)
	}
	switch f.kind {
	case "image":
		switch {
		case kind == "image/gif":
			with(&tg.DocumentAttributeAnimated{})
		case len(f.data) <= PHOTO_MAX && (kind == "image/jpeg" || kind == "image/png" || kind == "image/webp"):
			return &tg.InputMediaUploadedPhoto{File: held}
		default:
			document.ForceFile = true
		}
	case "sticker":
		with(&tg.DocumentAttributeSticker{Stickerset: &tg.InputStickerSetEmpty{}})
	case "audio":
		// what Telegram records as a voice note is one, whatever it is said to be
		if seconds, voice := opusSeconds(f.data); voice {
			document.MimeType = "audio/ogg"
			document.Attributes = []tg.DocumentAttributeClass{&tg.DocumentAttributeAudio{Voice: true, Duration: seconds}}
		} else {
			with(&tg.DocumentAttributeAudio{})
		}
	case "video":
		shape := mp4Shape(f.data)
		with(&tg.DocumentAttributeVideo{
			RoundMessage: f.Round, SupportsStreaming: true, Duration: shape.seconds, W: shape.width, H: shape.height,
		})
		if f.Animation {
			document.NosoundVideo = true
			with(&tg.DocumentAttributeAnimated{})
		}
	default:
		document.ForceFile = true
	}
	return document
}
