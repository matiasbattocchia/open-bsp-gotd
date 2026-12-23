package main

import (
	"context"
	"io"
	"mime"
	"net/http"
	"net/url"
	"path"
	"strings"
	"time"

	"github.com/gotd/td/telegram/uploader"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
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
	// FETCH_TIMEOUT bounds the fetch of a file from its consumer.
	FETCH_TIMEOUT = 5 * time.Minute
)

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
	data, err := fetch(ctx, o.m.receiverOf(o.session), o.mediaURL)
	if err != nil {
		return sent{}, err
	}
	out := outgoingFile{FilePayload: *file, kind: kind, data: data}
	if out.MimeType == "" {
		out.MimeType = http.DetectContentType(data)
	}
	media, err := o.upload(ctx, out)
	if err != nil {
		return sent{}, err
	}
	done, err := o.media(ctx, media)
	if _, photo := media.(*tg.InputMediaUploadedPhoto); photo && tgerr.Is(err,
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

// fetch downloads a dispatch's file. A relative media_url is the receiver's, whose
// session it is, at base.
func fetch(ctx context.Context, base, raw string) ([]byte, error) {
	at, err := url.Parse(raw)
	if err != nil {
		return nil, invalid("media_url: %v", err)
	}
	if !at.IsAbs() {
		receiver, err := url.Parse(base)
		if base == "" || err != nil {
			return nil, invalid("media_url is relative, and a session that pulls has no receiver to resolve it against")
		}
		at = receiver.ResolveReference(at)
		raw = at.String()
	}
	if at.Scheme != "https" && at.Scheme != "http" {
		return nil, invalid("media_url %s is no http address", raw)
	}
	ctx, cancel := context.WithTimeout(ctx, FETCH_TIMEOUT)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, raw, nil)
	if err != nil {
		return nil, invalid("media_url: %v", err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, unavailable("fetch media: %v", err)
	}
	defer resp.Body.Close()
	switch {
	case resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests:
		return nil, unavailable("fetch media: storage responded %d", resp.StatusCode)
	case resp.StatusCode >= 300: // a file storage no longer has, or never had, stays missing
		return nil, invalid("fetch media: storage responded %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, FILE_MAX+1))
	switch {
	case err != nil:
		return nil, unavailable("read media: %v", err)
	case len(data) > FILE_MAX:
		return nil, invalid("file too large: more than %d bytes", FILE_MAX)
	case len(data) == 0:
		return nil, invalid("an empty file: Telegram takes none")
	}
	return data, nil
}

// outgoingFile is a file on its way out.
type outgoingFile struct {
	FilePayload
	kind string
	data []byte
}

// upload sends a file's bytes to Telegram, and answers the medium to send. A failed
// upload is worth another go.
func (o *sending) upload(ctx context.Context, file outgoingFile) (tg.InputMediaClass, error) {
	name := file.name()
	var held tg.InputFileClass
	if err := o.m.limited(ctx, o.session, familyMedia, func(ctx context.Context) (err error) {
		held, err = uploader.NewUploader(o.api).FromBytes(ctx, name, file.data)
		return err
	}); err != nil {
		if refusedForGood(err) {
			return nil, unavailable("upload to Telegram: %v", err)
		}
		return nil, err
	}
	return file.media(held), nil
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
