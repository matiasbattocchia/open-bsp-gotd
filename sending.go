package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

// What a dispatch asks of Telegram (API.md, Dispatch): something said in a chat or
// done to what was said, a read or a typing, an entry of the address book. The body
// is contract 1's, and what it means what it does on open-bsp-whatsmeow.

// dispatchRequest is a dispatch's body.
type dispatchRequest struct {
	Type   string `json:"type"` // message | status | contact
	Record struct {
		ID                  string         `json:"id"`
		ExternalID          string         `json:"external_id"`
		OrganizationAddress string         `json:"organization_address"`
		ConversationAddress string         `json:"conversation_address"`
		Content             MessageContent `json:"content"`
		Status              map[string]any `json:"status"`
	} `json:"record"`
	// Where the bytes of a file part are fetched from, an absolute http address.
	MediaURL string `json:"media_url"`
	// The address-book write, for type "contact": the chat is the person, Name what
	// they are saved as (empty saves them as they call themselves), and Remove takes
	// the entry out instead.
	Contact *struct {
		Name   string `json:"name"`
		Remove bool   `json:"remove"`
	} `json:"contact"`
	// For type "message": until when the conversation stays engaged after this send
	// (RFC 3339), and the account shows online (presence.go).
	EngagedUntil string `json:"engaged_until"`
}

// unsent is on every refusal of a dispatch: nothing went out.
var unsent = map[string]any{"sent": false}

// once is what makes a send the same one when it is made again: its key, the id
// Telegram knows it by, 0 for one of its own, and when it was first tried.
// Interrupted is one the bridge stopped over, before anybody knew what came of it.
type once struct {
	key         string
	randomID    int64
	since       time.Time
	interrupted bool
}

// SEND_TIMEOUT is how long Telegram may leave a call that changes something
// unanswered.
var SEND_TIMEOUT = time.Minute

// unconfirmed is a call that left the bridge and whose outcome nobody can tell:
// Telegram took it and the line dropped, or it never answered. It is not a refusal,
// and says so: 504, and nothing about having been sent (API.md, Errors). Once is one
// that Telegram knows by no id of its own, so that made again it might happen twice: its
// key goes on answering the same.
type unconfirmed struct {
	cause error
	once  bool
}

func (e *unconfirmed) Error() string {
	return "Telegram may have done it, and its answer was lost: " + e.cause.Error()
}

func (e *unconfirmed) Unwrap() error { return e.cause }

// changing makes a call that changes something at Telegram, under the account's limits
// (limitedIn), for SEND_TIMEOUT at most, on one line (crossing). One that left and that
// Telegram neither did nor refused is unconfirmed: no answer came, or one that says that
// Telegram failed halfway, or was too busy to say.
func (m *Manager) changing(ctx context.Context, session *Session, family callFamily, chat string, call func(context.Context) error) error {
	return m.limitedIn(ctx, session, family, chat, func(ctx context.Context) error {
		ctx, cancel := context.WithTimeout(ctx, SEND_TIMEOUT)
		defer cancel()
		way := &crossing{}
		err := call(context.WithValue(ctx, crossingKey{}, way))
		said, answered := tgerr.As(err)
		switch {
		case err == nil:
			return nil
		case answered && said.Code >= 0 && said.Code < 500:
			return err
		case way.stayed(): // it had no line to go out on
			return fmt.Errorf("%w: %w", errNotConnected, err)
		case answered, way.left(), transient(err):
			return &unconfirmed{cause: err}
		}
		return err
	})
}

// unsendable is a dispatch the bridge itself refuses.
type unsendable struct {
	status        int
	code, message string
}

func (e *unsendable) Error() string { return e.message }

// invalid is a dispatch that can never be sent: 422.
func invalid(format string, args ...any) error {
	return &unsendable{http.StatusUnprocessableEntity, "invalid", fmt.Sprintf(format, args...)}
}

// unavailable is one that may be, tried again: 503.
func unavailable(format string, args ...any) error {
	return &unsendable{http.StatusServiceUnavailable, "", fmt.Sprintf(format, args...)}
}

func dispatchRefused(w http.ResponseWriter, err error) {
	var (
		refused *unsendable
		lost    *unconfirmed
	)
	if kept, ok := w.(*keepingWriter); ok {
		kept.answer.forGood = errors.As(err, &lost) && lost.once
		if said, ok := tgerr.As(err); ok {
			kept.telegram = said.Type
		}
	}
	switch {
	case errors.As(err, &refused):
		apiError(w, refused.status, refused.code, refused.message, unsent)
	case errors.Is(err, errNoChat):
		apiError(w, http.StatusUnprocessableEntity, "invalid", err.Error(), unsent)
	case errors.Is(err, errNobody):
		apiError(w, http.StatusUnprocessableEntity, "refused", err.Error(), unsent)
	default:
		refuse(w, err, unsent)
	}
}

// sent is what came of a dispatch: the external id of what it made, "" when nobody
// can tell; when, by Telegram's clock, zero when it does not say; whether Telegram made
// the message with no words in it; and what a bot answered on the spot.
type sent struct {
	id       string
	at       time.Time
	wordless bool
	answer   *pressAnswer
}

// send sends a dispatch for the session and answers it.
func (s *Server) send(w http.ResponseWriter, r *http.Request, session *Session, req dispatchRequest, same once) {
	manager, ctx := s.manager(), r.Context()
	if _, err := session.api(); err != nil {
		dispatchRefused(w, err)
		return
	}
	if session.state() == stateRestricted {
		frozen(w, unsent)
		return
	}
	written := strings.TrimSpace(req.Record.ConversationAddress)
	if written == "" {
		dispatchRefused(w, invalid("record has no conversation_address"))
		return
	}
	switch req.Type {
	case "message", "status", "contact":
	default:
		dispatchRefused(w, invalid("unknown dispatch type %q", req.Type))
		return
	}
	chat, err := manager.resolve(ctx, session, written)
	if err != nil {
		dispatchRefused(w, err)
		return
	}
	if req.Type != "contact" && !s.watchedFirst(w, r, session, written, chat) {
		return
	}

	switch req.Type {
	case "message":
		out := &sending{m: manager, session: session, chat: chat, content: req.Record.Content, mediaURL: req.MediaURL, once: same}
		done, err := out.send(ctx)
		if err != nil {
			dispatchRefused(w, err)
			return
		}
		if until, err := time.Parse(time.RFC3339, req.EngagedUntil); err == nil {
			manager.holdOnline(session, until)
		}
		answer := map[string]any{"status": "sent"}
		if done.id != "" {
			answer["external_id"] = done.id
		}
		if !done.at.IsZero() {
			answer["timestamp"] = stamp(done.at)
		}
		if done.answer != nil {
			answer["answer"] = done.answer
		}
		if len(out.leftOut) > 0 {
			answer["left_out"] = out.leftOut
		}
		// What comes back from there comes from the chat Telegram files it under, and
		// the consumer files that with the one it wrote.
		if chat != written {
			answer["conversation_address"] = chat
		}
		writeJSON(w, answer)

	case "status":
		if err := manager.sendStatus(ctx, session, chat, req); err != nil {
			dispatchRefused(w, err)
			return
		}
		writeJSON(w, map[string]any{})

	case "contact":
		name, err := manager.writeContact(ctx, session, chat, req)
		if err != nil {
			dispatchRefused(w, err)
			return
		}
		writeJSON(w, map[string]any{"status": "sent", "name": name})
	}
}

// watchedFirst answers whether the session's rule admits a send into a chat, by its
// address however the dispatch wrote it: a rule names it no other way (API.md, Watch it
// first). Refused, it writes 409 outside_filter, and nothing is sent: the consumer
// watches the chat, then sends.
func (s *Server) watchedFirst(w http.ResponseWriter, r *http.Request, session *Session, written, chat string) bool {
	manager := s.manager()
	kind, name, members, err := manager.newRun(session, nil, nil).chatFacts(r.Context(), chat)
	var verdict filterVerdict
	if err == nil {
		verdict, err = manager.judgeChat(r.Context(), session,
			sighting{chat: chat, kind: kind, line: lineTraffic, name: name, members: members})
	}
	if err != nil {
		ruleUnavailable(w, err, unsent)
		return false
	}
	if !verdict.admits() {
		apiError(w, http.StatusConflict, "outside_filter",
			fmt.Sprintf("%s is outside session %s's filter: watch it first", written, session.key()), unsent)
		return false
	}
	return true
}

// sendStatus marks a chat read up to a message, or shows the account typing in it,
// each when the row says it did so within the last minute: a consumer forwards the
// row when either moved.
func (m *Manager) sendStatus(ctx context.Context, session *Session, chat string, req dispatchRequest) error {
	recent := func(key string) bool {
		value, _ := req.Record.Status[key].(string)
		at, err := time.Parse(time.RFC3339, value)
		return err == nil && m.now().Sub(at) <= time.Minute
	}
	if recent("typing") {
		if err := m.sayTyping(ctx, session, chat); err != nil {
			return err
		}
	}
	if !recent("read") {
		return nil
	}
	at, err := session.parseMessageID(req.Record.ExternalID)
	if err != nil {
		return invalid("%v", err)
	}
	if at.chat != chat {
		return invalid("%s is no message of %s", req.Record.ExternalID, chat)
	}
	return m.markRead(ctx, session, at)
}

// markRead marks a chat read up to a message.
func (m *Manager) markRead(ctx context.Context, session *Session, at messageKey) error {
	api, err := session.api()
	if err != nil {
		return err
	}
	if strings.HasPrefix(at.chat, "-100") {
		channel, err := session.peers.channel(ctx, at.chat)
		if err != nil {
			return err
		}
		return m.changing(ctx, session, familySend, at.chat, func(ctx context.Context) error {
			_, err := api.ChannelsReadHistory(ctx, &tg.ChannelsReadHistoryRequest{Channel: channel, MaxID: at.id})
			return err
		})
	}
	peer, err := session.peers.input(ctx, at.chat)
	if err != nil {
		return err
	}
	var done *tg.MessagesAffectedMessages
	if err := m.changing(ctx, session, familySend, at.chat, func(ctx context.Context) (err error) {
		done, err = api.MessagesReadHistory(ctx, &tg.MessagesReadHistoryRequest{Peer: peer, MaxID: at.id})
		return err
	}); err != nil {
		return err
	}
	session.link.affected(m.life, done)
	return nil
}

// writeContact saves a person in the account's address book, or takes them out, and
// answers the name they were saved under. A person saved with no name is saved as
// they call themselves, so the entry is never nameless when Telegram knows better.
// Nobody's number is shared by it.
func (m *Manager) writeContact(ctx context.Context, session *Session, chat string, req dispatchRequest) (string, error) {
	if req.Contact == nil {
		return "", invalid("contact dispatch carries no contact")
	}
	if !positive(chat) || chat == session.Address {
		return "", invalid("%s is not a person: only somebody else's direct chat has an address-book entry", chat)
	}
	api, err := session.api()
	if err != nil {
		return "", err
	}
	person, err := session.peers.person(ctx, chat)
	if err != nil {
		return "", err
	}
	name := strings.TrimSpace(req.Contact.Name)
	if known, _, err := session.peers.get(ctx, chat); err != nil {
		return "", err
	} else if name == "" {
		name = known.name
	}
	var answer tg.UpdatesClass
	if err := m.changing(ctx, session, familyPeople, chat, func(ctx context.Context) (err error) {
		if req.Contact.Remove {
			name = ""
			answer, err = api.ContactsDeleteContacts(ctx, []tg.InputUserClass{person})
			return err
		}
		first, last, _ := strings.Cut(name, " ")
		answer, err = api.ContactsAddContact(ctx, &tg.ContactsAddContactRequest{
			ID: person, FirstName: first, LastName: strings.TrimSpace(last),
		})
		return err
	}); err != nil {
		return "", err
	}
	session.book.forget()
	if err := m.meetAnswer(ctx, session, answer); err != nil { // it is done all the same
		m.log.Error("whom an address-book write's answer names is not kept", "session", session.key(), "error", err)
	}
	m.heard(session, chat, answer)
	return name, nil
}

// sending is one message dispatch on its way.
type sending struct {
	m        *Manager
	session  *Session
	chat     string
	content  MessageContent
	mediaURL string
	once     once
	// What the dispatch asked for that this message goes without (without).
	leftOut []string

	api  *tg.Client
	peer tg.InputPeerClass
}

// without notes a field of the content that Telegram has no way to carry, or that names
// nothing it could. The message goes all the same, and its answer says so.
func (o *sending) without(field string) {
	if !slices.Contains(o.leftOut, field) {
		o.leftOut = append(o.leftOut, field)
	}
}

// send sends it, by what its content is. A forward that names a message is that message,
// forwarded by Telegram, which marks no other: what it carries beside is for a platform
// that marks what it is given, as WhatsApp does, and its answer says it was put aside. One
// that names none goes out as what it carries, with no mark, which the answer says.
func (o *sending) send(ctx context.Context) (done sent, err error) {
	if o.api, err = o.session.api(); err != nil {
		return done, err
	}
	if o.peer, err = o.session.peers.input(ctx, o.chat); err != nil {
		return done, err
	}
	content := o.content
	acts := content.Type == "data" && (content.Kind == "reaction" || content.Kind == "edit" || content.Kind == "revoke")
	if content.Forwarded && !acts {
		brings := content.brings()
		if content.ReMessageID != "" {
			if _, err := o.session.parseMessageID(content.ReMessageID); err == nil || len(brings) == 0 {
				o.leftOut = brings
				return o.forward(ctx)
			}
			o.without("re_message_id")
		}
		o.without("forwarded")
	}
	switch content.Type {
	case "text":
		if strings.TrimSpace(content.Text) == "" {
			return done, invalid("text message with empty text")
		}
		if done, pressed, err := o.press(ctx); err != nil || pressed {
			return done, err
		}
		return o.text(ctx, content)
	case "file":
		return o.file(ctx)
	case "data":
		switch content.Kind {
		case "reaction":
			return o.react(ctx)
		case "edit":
			return o.edit(ctx)
		case "revoke":
			return o.revoke(ctx)
		case "location":
			return o.location(ctx)
		case "contacts":
			return o.contact(ctx)
		}
		return done, invalid("unsupported data kind %q", content.Kind)
	}
	return done, invalid("unsupported content type %q", content.Type)
}

// referenced is the message a dispatch acts on, which is in the chat it names.
func (o *sending) referenced(what string) (messageKey, error) {
	at, err := o.session.parseMessageID(o.content.ReMessageID)
	if err != nil {
		return at, invalid("%s without a valid re_message_id: %q", what, o.content.ReMessageID)
	}
	if at.chat != o.chat {
		return at, invalid("%s: %s is no message of %s", what, o.content.ReMessageID, o.chat)
	}
	return at, nil
}

// replyTo is what a message answers, and the part it quotes, nil when it answers
// nothing. A forward answers nothing, being a copy of another; and what names no
// message is let go, as on WhatsApp, and the answer says so.
func (o *sending) replyTo(ctx context.Context) tg.InputReplyToClass {
	content := o.content
	if content.ReMessageID == "" || content.Forwarded {
		return nil
	}
	at, err := o.session.parseMessageID(content.ReMessageID)
	if err == nil {
		err = o.leaves(ctx, at)
	}
	if err != nil {
		o.without("re_message_id")
		return nil
	}
	reply := &tg.InputReplyToMessage{ReplyToMsgID: at.id}
	if at.chat != o.chat {
		peer, err := o.session.peers.input(ctx, at.chat)
		if err != nil {
			o.without("re_message_id")
			return nil
		}
		reply.SetReplyToPeerID(peer)
	}
	if content.Quote != nil && content.Quote.Text != "" {
		reply.SetQuoteText(content.Quote.Text)
		reply.SetQuoteOffset(content.Quote.Offset)
		if entities := o.inputEntities(ctx, content.Quote.Entities); len(entities) > 0 {
			reply.SetQuoteEntities(entities)
		}
	}
	return reply
}

// words are a content's text and its entities: the ones it brings, or those its
// markdown says when it brings none. A mention names somebody by an address, or by
// an `@Name` token of the text.
func (o *sending) words(ctx context.Context, content MessageContent) (string, []tg.MessageEntityClass) {
	text, entities := content.Text, content.Entities
	if entities == nil {
		text, entities = fromMarkdown(text)
	}
	return text, o.inputEntities(ctx, nameMentions(text, entities, content.Mentions))
}

// inputEntities are entities as a call takes them. What Telegram finds in a text by
// itself (a url, an @handle, a hashtag) is left to it, and so is a person it was
// never told of, whose words stay.
func (o *sending) inputEntities(ctx context.Context, from []TextEntity) []tg.MessageEntityClass {
	var entities []tg.MessageEntityClass
	add := func(entity tg.MessageEntityClass) { entities = append(entities, entity) }
	for _, one := range from {
		at, length := one.Offset, one.Length
		switch one.Type {
		case "bold":
			add(&tg.MessageEntityBold{Offset: at, Length: length})
		case "italic":
			add(&tg.MessageEntityItalic{Offset: at, Length: length})
		case "underline":
			add(&tg.MessageEntityUnderline{Offset: at, Length: length})
		case "strike":
			add(&tg.MessageEntityStrike{Offset: at, Length: length})
		case "spoiler":
			add(&tg.MessageEntitySpoiler{Offset: at, Length: length})
		case "code":
			add(&tg.MessageEntityCode{Offset: at, Length: length})
		case "pre":
			add(&tg.MessageEntityPre{Offset: at, Length: length, Language: one.Language})
		case "link":
			if one.URL != "" {
				add(&tg.MessageEntityTextURL{Offset: at, Length: length, URL: one.URL})
			}
		case "quote":
			add(&tg.MessageEntityBlockquote{Offset: at, Length: length, Collapsed: one.Collapsed})
		case "custom_emoji":
			if id, err := strconv.ParseInt(one.ID, 10, 64); err == nil {
				add(&tg.MessageEntityCustomEmoji{Offset: at, Length: length, DocumentID: id})
			}
		case "date":
			if date, err := time.Parse(time.RFC3339, one.Date); err == nil {
				add(&tg.MessageEntityFormattedDate{Offset: at, Length: length, Date: int(date.Unix())})
			}
		case "mention":
			if one.Address == "" {
				continue
			}
			person, err := o.session.peers.person(ctx, one.Address)
			if err != nil {
				o.m.log.Warn("a mention goes out as plain text", "session", o.session.key(), "error", err)
				continue
			}
			add(&tg.InputMessageEntityMentionName{Offset: at, Length: length, UserID: person})
		}
	}
	return entities
}

// text sends a text.
func (o *sending) text(ctx context.Context, content MessageContent) (sent, error) {
	text, entities := o.words(ctx, content)
	if strings.TrimSpace(text) == "" {
		return sent{}, invalid("text message with nothing but marks")
	}
	req := &tg.MessagesSendMessageRequest{Peer: o.peer, Message: text, ReplyTo: o.replyTo(ctx)}
	if len(entities) > 0 {
		req.SetEntities(entities)
	}
	return o.say(ctx, func(msg *tg.Message) bool {
		return strings.TrimSpace(msg.Message) == strings.TrimSpace(text)
	}, &req.ReplyTo, func(ctx context.Context, randomID int64) (tg.UpdatesClass, error) {
		req.RandomID = randomID
		return o.api.MessagesSendMessage(ctx, req)
	})
}

// media sends what a message carries beside its text, under a caption when it has
// one. Which kinds take none is Telegram's to say: a caption missing from the message
// it made was left out.
func (o *sending) media(ctx context.Context, media tg.InputMediaClass) (sent, error) {
	text, entities := o.words(ctx, o.content)
	req := &tg.MessagesSendMediaRequest{Peer: o.peer, Media: media, Message: text, ReplyTo: o.replyTo(ctx)}
	if len(entities) > 0 {
		req.SetEntities(entities)
	}
	done, err := o.say(ctx, func(msg *tg.Message) bool {
		return msg.Media != nil && strings.TrimSpace(msg.Message) == strings.TrimSpace(text)
	}, &req.ReplyTo, func(ctx context.Context, randomID int64) (tg.UpdatesClass, error) {
		req.RandomID = randomID
		return o.api.MessagesSendMedia(ctx, req)
	})
	if done.wordless && strings.TrimSpace(text) != "" {
		o.without("text")
	}
	return done, err
}

// brings names what a content carries of its own.
func (c MessageContent) brings() (fields []string) {
	if strings.TrimSpace(c.Text) != "" {
		fields = append(fields, "text")
	}
	if c.File != nil {
		fields = append(fields, "file")
	}
	if len(c.Data) > 0 {
		fields = append(fields, "data")
	}
	return fields
}

// forward has Telegram forward the message re_message_id names, from whatever chat it
// is in, under the name of who wrote it. Out of a chat the rule ignores it is refused as a
// send into one is (watchedFirst), since it would carry the chat's words to another.
func (o *sending) forward(ctx context.Context) (sent, error) {
	at, err := o.session.parseMessageID(o.content.ReMessageID)
	if err != nil {
		return sent{}, invalid("a forward of no message: %q", o.content.ReMessageID)
	}
	if err := o.leaves(ctx, at); err != nil {
		return sent{}, err
	}
	if ignored, err := o.m.ignores(ctx, o.session, at.chat); err != nil {
		return sent{}, &unsendable{http.StatusServiceUnavailable, "filter_unavailable", "the session's rule cannot be read: " + err.Error()}
	} else if ignored {
		return sent{}, &unsendable{http.StatusConflict, "outside_filter",
			fmt.Sprintf("%s is ignored by session %s's filter: nothing is forwarded out of it", at.chat, o.session.key())}
	}
	from, err := o.session.peers.input(ctx, at.chat)
	if err != nil {
		return sent{}, err
	}
	return o.say(ctx, func(msg *tg.Message) bool {
		_, forwarded := msg.GetFwdFrom()
		return forwarded
	}, nil, func(ctx context.Context, randomID int64) (tg.UpdatesClass, error) {
		return o.api.MessagesForwardMessages(ctx, &tg.MessagesForwardMessagesRequest{
			FromPeer: from, ID: []int{at.id}, RandomID: []int64{randomID}, ToPeer: o.peer,
		})
	})
}

// say makes a call that puts a message in the chat, and answers its id. A message
// that answers one that is gone goes out answering nothing. One Telegram says it
// has already, under the same random id, went out the first time it was tried: like
// tells it among the account's own there since.
func (o *sending) say(
	ctx context.Context, like func(*tg.Message) bool, reply *tg.InputReplyToClass,
	call func(ctx context.Context, randomID int64) (tg.UpdatesClass, error),
) (sent, error) {
	randomID := o.once.randomID
	if randomID == 0 {
		randomID = rand.Int64()
	}
	var answer tg.UpdatesClass
	make := func(ctx context.Context) (err error) {
		answer, err = call(ctx, randomID)
		return err
	}
	err := o.m.changing(ctx, o.session, familySend, o.chat, make)
	if reply != nil && *reply != nil && tgerr.Is(err, "REPLY_MESSAGE_ID_INVALID", "REPLY_TO_INVALID", "QUOTE_TEXT_INVALID") {
		if quoting, ok := (*reply).(*tg.InputReplyToMessage); ok && tgerr.Is(err, "QUOTE_TEXT_INVALID") {
			*reply = &tg.InputReplyToMessage{ReplyToMsgID: quoting.ReplyToMsgID, ReplyToPeerID: quoting.ReplyToPeerID}
			o.without("quote")
		} else {
			*reply = nil
			o.without("re_message_id")
		}
		err = o.m.changing(ctx, o.session, familySend, o.chat, make)
	}
	if tgerr.Is(err, "RANDOM_ID_DUPLICATE") {
		return o.already(ctx, like)
	}
	if err != nil {
		return sent{}, err
	}
	if err := o.m.meetAnswer(ctx, o.session, answer); err != nil {
		o.m.log.Error("whom a send's answer names is not kept", "session", o.session.key(), "error", err)
	}
	o.m.heard(o.session, o.chat, answer)
	if id, at, wordless := messageIn(answer, randomID); id != 0 {
		return sent{id: o.session.messageID(o.chat, id), at: at, wordless: wordless}, nil
	}
	o.m.log.Error("Telegram sent a message and did not name it", "session", o.session.key(), "chat", o.chat)
	return sent{}, nil
}

// messageIn is what the answer to a send says of the message it made: its number, 0
// when it does not name it; its time, zero when it does not give it; and whether it
// shows the message and there are no words in it.
func messageIn(answer tg.UpdatesClass, randomID int64) (id int, at time.Time, wordless bool) {
	if short, ok := answer.(*tg.UpdateShortSentMessage); ok {
		return short.ID, unix(short.Date), false
	}
	updates, _, _ := named(answer)
	for _, update := range updates {
		if made, ok := update.(*tg.UpdateMessageID); ok && made.RandomID == randomID {
			id = made.ID
			break
		}
	}
	for _, update := range updates {
		var made tg.MessageClass
		switch update := update.(type) {
		case *tg.UpdateNewMessage:
			made = update.Message
		case *tg.UpdateNewChannelMessage:
			made = update.Message
		}
		if made == nil || (id != 0 && made.GetID() != id) {
			continue
		}
		if msg, ok := made.(*tg.Message); ok {
			return msg.ID, unix(msg.Date), strings.TrimSpace(msg.Message) == ""
		}
		return made.GetID(), time.Time{}, false
	}
	return id, time.Time{}, false
}

// ALREADY_SEARCHED is how many of a chat's newest messages are searched for one that an
// earlier try made.
const ALREADY_SEARCHED = 5 * HISTORY_PAGE

// already finds the message an earlier try of this send made: of the account's own in
// the chat that are like it, and that no other dispatch was answered with, the one
// nearest to the first try. One it does not find is not said to be sent: Telegram has it,
// by its own word, and nobody can tell which it is.
func (o *sending) already(ctx context.Context, like func(*tg.Message) bool) (sent, error) {
	since := o.once.since
	if since.IsZero() {
		since = o.m.now()
	}
	read, err := o.m.stretchBefore(ctx, o.session, o.chat, o.m.limited, 0, ALREADY_SEARCHED, since.Add(-time.Minute))
	if err != nil {
		return sent{}, &unconfirmed{cause: fmt.Errorf("the message sent before is not looked for: %w", err)}
	}
	var (
		found sent
		away  time.Duration
	)
	for _, class := range slices.Backward(read.messages) {
		msg, ok := class.(*tg.Message)
		if !ok || !(msg.Out || o.chat == o.session.Address) || !like(msg) {
			continue
		}
		id := o.session.messageID(o.chat, msg.ID)
		if another, err := o.m.store.answeredWith(ctx, o.session.key().String(), id, o.once.key); err != nil {
			return sent{}, &unconfirmed{cause: err}
		} else if another {
			continue
		}
		at := unix(msg.Date)
		if off := at.Sub(since).Abs(); found.id == "" || off < away {
			found, away = sent{id: id, at: at}, off
		}
	}
	if found.id == "" {
		return sent{}, &unconfirmed{cause: errors.New("Telegram has this message already, and the bridge does not find it in the chat")}
	}
	return found, nil
}

// location sends a place, with its name when it has one.
func (o *sending) location(ctx context.Context) (sent, error) {
	var place LocationData
	if err := json.Unmarshal(o.content.Data, &place); err != nil {
		return sent{}, invalid("invalid location data: %v", err)
	}
	point := &tg.InputGeoPoint{Lat: place.Latitude, Long: place.Longitude}
	if place.Name == "" && place.Address == "" {
		return o.media(ctx, &tg.InputMediaGeoPoint{GeoPoint: point})
	}
	return o.media(ctx, &tg.InputMediaVenue{GeoPoint: point, Title: cmp.Or(place.Name, place.Address), Address: place.Address})
}

// contact sends somebody's card. Telegram's holds one person.
func (o *sending) contact(ctx context.Context) (sent, error) {
	var cards []ContactData
	if err := json.Unmarshal(o.content.Data, &cards); err != nil {
		return sent{}, invalid("invalid contacts data: %v", err)
	}
	if len(cards) != 1 {
		return sent{}, invalid("%d contacts: Telegram's card holds one person, a dispatch each", len(cards))
	}
	card := cards[0]
	name, vcard := buildVcard(card)
	first, last := card.Name.FirstName, card.Name.LastName
	if first == "" {
		first, last = cmp.Or(name, last), ""
	}
	media := &tg.InputMediaContact{FirstName: first, LastName: last, Vcard: vcard}
	if len(card.Phones) > 0 {
		media.PhoneNumber = strings.Map(dropLineBreak, card.Phones[0].Phone)
	}
	return o.media(ctx, media)
}

// buildVcard writes a contact as a vCard 3.0 and returns it with the name the
// card displays. N carries the structured fields when the contact gives any;
// otherwise the whole name is the given name, so every address book shows it
// exactly as written, in any name order, and a multi-word surname or a business
// name is never split.
func buildVcard(contact ContactData) (name, vcard string) {
	n := contact.Name
	name = n.FormattedName
	if name == "" {
		name = strings.Join(slices.DeleteFunc(
			[]string{n.Prefix, n.FirstName, n.MiddleName, n.LastName, n.Suffix},
			func(part string) bool { return part == "" },
		), " ")
	}
	family, given := n.LastName, n.FirstName
	if family == "" && given == "" && n.MiddleName == "" && n.Prefix == "" && n.Suffix == "" {
		given = name
	}
	var b strings.Builder
	b.WriteString("BEGIN:VCARD\nVERSION:3.0\n")
	fmt.Fprintf(&b, "N:%s;%s;%s;%s;%s\n", vcardText(family), vcardText(given),
		vcardText(n.MiddleName), vcardText(n.Prefix), vcardText(n.Suffix))
	b.WriteString("FN:" + vcardText(name) + "\n")
	for _, phone := range contact.Phones {
		fmt.Fprintf(&b, "TEL;type=CELL:%s\n", strings.Map(dropLineBreak, phone.Phone))
	}
	b.WriteString("END:VCARD")
	return name, b.String()
}

// vcardText escapes a vCard text value: a backslash, comma or semicolon is
// prefixed with a backslash, and a line break is the two characters `\n`.
var vcardText = strings.NewReplacer(
	`\`, `\\`, `,`, `\,`, `;`, `\;`, "\r\n", `\n`, "\n", `\n`, "\r", `\n`,
).Replace

// dropLineBreak keeps a TEL value on its line; a number needs no other escaping.
func dropLineBreak(r rune) rune {
	if r == '\r' || r == '\n' {
		return -1
	}
	return r
}

// react puts the account's emoji on a message, in the place of whatever it had
// there, as on WhatsApp; or takes one back, or all of them when it names none.
func (o *sending) react(ctx context.Context) (sent, error) {
	at, err := o.referenced("reaction")
	if err != nil {
		return sent{}, err
	}
	var data struct {
		Action  string `json:"action"`
		Unicode string `json:"unicode"`
		Name    string `json:"name"`
	}
	if err := json.Unmarshal(o.content.Data, &data); err != nil {
		return sent{}, invalid("invalid reaction data: %v", err)
	}
	// Telegram names an emoji without the mark that asks for its coloured form
	emoji := strings.ReplaceAll(data.Unicode, "\uFE0F", "")
	if emoji == "" && strings.HasPrefix(data.Name, customEmoji) {
		emoji = data.Name
	}
	action := "added"
	wanted := []string{emoji}
	if data.Action == "removed" || emoji == "" {
		action, wanted = "removed", nil
		has, err := o.m.newRun(o.session, nil, nil).reactionsOn(ctx, at)
		if err != nil {
			return sent{}, err
		}
		for _, other := range has[o.session.Address] {
			if emoji != "" && other != emoji {
				wanted = append(wanted, other)
			}
		}
		if emoji == "" && len(has[o.session.Address]) > 0 {
			emoji = has[o.session.Address][0]
		}
	}
	req := &tg.MessagesSendReactionRequest{Peer: o.peer, MsgID: at.id}
	var now []tg.ReactionClass
	for _, one := range wanted {
		reaction, err := reactionOf(one)
		if err != nil {
			return sent{}, err
		}
		now = append(now, reaction)
	}
	if len(now) > 0 {
		req.SetReaction(now)
	}
	var answer tg.UpdatesClass
	err = o.m.changing(ctx, o.session, familySend, o.chat, func(ctx context.Context) (err error) {
		answer, err = o.api.MessagesSendReaction(ctx, req)
		return err
	})
	if err != nil && !tgerr.Is(err, "MESSAGE_NOT_MODIFIED") { // it has it, or has it not, already
		return sent{}, err
	}
	return o.reactionMade(ctx, at, answer, emoji, action), nil
}

func reactionOf(emoji string) (tg.ReactionClass, error) {
	digits, custom := strings.CutPrefix(emoji, customEmoji)
	if !custom {
		return &tg.ReactionEmoji{Emoticon: emoji}, nil
	}
	id, err := strconv.ParseInt(digits, 10, 64)
	if err != nil {
		return nil, invalid("%q names no custom emoji", emoji)
	}
	return &tg.ReactionCustomEmoji{DocumentID: id}, nil
}

// reactionMade has the session take in the answer to a reaction, which says those the message
// has now, in an update of theirs or in an edit of the message: Telegram tells the client that
// reacted nowhere else. It answers the id of the line that says it, or that said it before,
// and when it was made, zero when Telegram does not say or when it changes nothing: it dates
// none that is taken back.
func (o *sending) reactionMade(ctx context.Context, at messageKey, answer tg.UpdatesClass, emoji, action string) sent {
	r := o.m.newRun(o.session, nil, nil)
	answered := int(o.m.now().Unix())
	one := reacted{who: o.session.Address, emoji: emoji, at: answered}
	var of tg.UpdateClass
	updates, _, _ := named(answer)
	for _, class := range updates {
		var set tg.MessageReactions
		switch update := class.(type) {
		case *tg.UpdateMessageReactions:
			if (messageKey{peerAddress(update.Peer), update.MsgID}) != at {
				continue
			}
			set = update.Reactions
		case *tg.UpdateEditMessage:
			if chat, _ := updateChat(update); (messageKey{chat, update.Message.GetID()}) != at {
				continue
			}
			if msg, ok := update.Message.(*tg.Message); ok {
				set, one.at = msg.Reactions, cmp.Or(touched(msg), one.at)
			}
		default:
			continue
		}
		of = class
		who, _ := r.reactors(at.chat, set)
		for _, its := range who {
			if its.key() == one.key() {
				one.at = cmp.Or(its.at, one.at)
			}
		}
	}
	if of == nil && answer != nil {
		o.m.heard(o.session, o.chat, answer)
	}
	if of != nil {
		for _, line := range o.m.heardOut(ctx, o.session, o.chat, answer, of, answered) {
			var data struct{ Action, Name string }
			if line.SenderAddress == one.who && json.Unmarshal(line.Content.Data, &data) == nil && data.Action == action && data.Name == emoji {
				made := sent{id: line.ExternalID}
				if !line.undated && action == "added" {
					made.at, _ = time.Parse(time.RFC3339, line.Timestamp)
				}
				return made
			}
		}
	}
	// It was said already; or is not yet, and this is what its line is to have.
	is, err := r.reactionsOn(ctx, at)
	dated, unread := r.datesOn(ctx, at)
	if err := errors.Join(err, unread); err != nil {
		o.m.log.Error("whether a reaction was said is not read", "session", o.session.key(), "error", err)
	}
	if last := dated[one.key()]; last != 0 && slices.Contains(is[one.who], emoji) == (action == "added") {
		one.at = last
	} else {
		one.at = saidAt(one.at, last, action)
	}
	return sent{id: o.session.reactionID(at, one, action)}
}

// edit gives a message of the account's a new text, or a new caption.
func (o *sending) edit(ctx context.Context) (sent, error) {
	at, err := o.referenced("edit")
	if err != nil {
		return sent{}, err
	}
	text, entities := o.words(ctx, o.content)
	if strings.TrimSpace(text) == "" {
		return sent{}, invalid("edit with empty text")
	}
	req := &tg.MessagesEditMessageRequest{Peer: o.peer, ID: at.id}
	req.SetMessage(text)
	if len(entities) > 0 {
		req.SetEntities(entities)
	}
	var answer tg.UpdatesClass
	err = o.m.changing(ctx, o.session, familySend, o.chat, func(ctx context.Context) (err error) {
		answer, err = o.api.MessagesEditMessage(ctx, req)
		return err
	})
	if err != nil && !tgerr.Is(err, "MESSAGE_NOT_MODIFIED") { // it says so already
		return sent{}, err
	}
	original := o.session.messageID(at.chat, at.id)
	updates, users, chats := named(answer)
	for _, update := range updates {
		var class tg.MessageClass
		switch update := update.(type) {
		case *tg.UpdateEditMessage:
			class = update.Message
		case *tg.UpdateEditChannelMessage:
			class = update.Message
		}
		if msg, ok := class.(*tg.Message); ok && msg.ID == at.id {
			// the id the line that says it will have (actions.go)
			r := o.m.newRun(o.session, users, chats)
			if err := o.session.peers.meet(ctx, users, chats); err != nil {
				o.m.log.Error("whom an edit's answer names is not kept", "session", o.session.key(), "error", err)
			}
			o.m.heard(o.session, o.chat, answer)
			when := unix(msg.EditDate)
			return sent{id: editID(original, when, r.standing(ctx, at.chat, msg).content), at: when}, nil
		}
	}
	if answer != nil {
		o.m.heard(o.session, o.chat, answer)
	}
	return sent{id: editID(original, o.m.now(), MessageContent{Text: text})}, nil
}

// revoke takes a message back for everyone: the account's own, or, for an admin,
// anybody's.
func (o *sending) revoke(ctx context.Context) (sent, error) {
	at, err := o.referenced("revoke")
	if err != nil {
		return sent{}, err
	}
	var channel tg.InputChannelClass
	if strings.HasPrefix(at.chat, "-100") {
		if channel, err = o.session.peers.channel(ctx, at.chat); err != nil {
			return sent{}, err
		}
	}
	if err := o.m.changing(ctx, o.session, familySend, o.chat, func(ctx context.Context) (err error) {
		if channel != nil {
			_, err = o.api.ChannelsDeleteMessages(ctx, &tg.ChannelsDeleteMessagesRequest{Channel: channel, ID: []int{at.id}})
			return err
		}
		_, err = o.api.MessagesDeleteMessages(ctx, &tg.MessagesDeleteMessagesRequest{Revoke: true, ID: []int{at.id}})
		return err
	}); err != nil {
		return sent{}, err
	}
	o.m.heard(o.session, o.chat, nil)
	return sent{id: o.session.messageID(at.chat, at.id) + "/deleted"}, nil
}
