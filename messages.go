package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"maps"
	"strconv"
	"strings"
	"time"

	"github.com/gotd/td/tg"
)

// A message, as Telegram sends it, into the line the bridge delivers: CONTRACT.md's
// Messages, Message fields, Buttons and Formatting, live and in history alike.

// nameOf is what the account calls somebody, or a chat's title, as far as the
// bridge knows.
func (r *run) nameOf(ctx context.Context, address string) string {
	if address == r.session.Address {
		return r.session.ownName()
	}
	_, name, _, err := r.chatFacts(ctx, address)
	if err != nil {
		r.m.log.Warn("a name is not read", "session", r.session.key(), "error", err)
	}
	return name
}

// member is somebody as a room line names them.
func (r *run) member(ctx context.Context, id int64) groupMember {
	return groupMember{Address: userAddress(id), Name: r.memberName(ctx, id)}
}

func (r *run) memberName(ctx context.Context, id int64) string {
	address := userAddress(id)
	if user := r.users[id]; user != nil && address != r.session.Address {
		return personName(user)
	}
	return r.nameOf(ctx, address)
}

// memberBot is whether somebody is a bot, nil when Telegram never said who they are.
func (r *run) memberBot(ctx context.Context, id int64) *bool {
	if user := r.users[id]; user != nil {
		return &user.Bot
	}
	known, met, err := r.session.peers.get(ctx, userAddress(id))
	if err != nil {
		r.m.log.Warn("a member is not read", "session", r.session.key(), "error", err)
	}
	if !met {
		return nil
	}
	bot := known.kind == peerBot
	return &bot
}

// author names who wrote a line, on it.
func (r *run) author(ctx context.Context, line *WebhookMessage, address string) {
	line.SenderAddress = address
	if address == r.session.Address {
		line.SenderName = r.session.ownName()
		return
	}
	if id, err := strconv.ParseInt(address, 10, 64); err == nil && r.users[id] != nil {
		user := r.users[id]
		line.SenderName, line.SenderSaved = personName(user), user.Contact
		line.SenderUsername, line.SenderPhone, line.SenderBot = handleOf(user.Username, user.Usernames), user.Phone, user.Bot
		if photo, ok := user.Photo.(*tg.UserProfilePhoto); ok {
			line.SenderPicture = &senderPicture{ID: strconv.FormatInt(photo.PhotoID, 10), Visibility: visibilityOf(user, photo)}
		}
		return
	}
	known, found, err := r.session.peers.get(ctx, address)
	if err != nil {
		r.m.log.Warn("an author is not read", "session", r.session.key(), "error", err)
	}
	if found {
		line.SenderName, line.SenderUsername, line.SenderSaved = known.name, known.username, known.saved
		line.SenderPhone, line.SenderBot = known.phone, known.kind == peerBot
	}
}

func visibilityOf(user *tg.User, photo *tg.UserProfilePhoto) pictureVisibility {
	return pictureVisibility{Personal: photo.Personal, Min: user.Min, Contact: user.Contact, Mutual: user.MutualContact}
}

// on stamps what a chat's lines say of it on a message.
func (f facts) on(line *WebhookMessage) {
	line.ConversationName, line.ConversationMembers, line.ConversationCommunity = f.name, f.members, f.community
	line.ConversationAdmin, line.ConversationAnnounce = f.admin, f.announce
	line.ConversationBroadcast, line.ConversationUsername = f.broadcast, f.username
	line.Muted, line.Archived = f.muted, f.archived
}

func sentStatus(at time.Time) map[string]any { return map[string]any{"sent": stamp(at)} }

// with is a line's status with more said of it.
func with(status, more map[string]any) map[string]any {
	if status == nil {
		return more
	}
	maps.Copy(status, more)
	return status
}

// senderOf is who wrote a message: the account for its own, whatever it wrote it
// as; the channel or the group for a post, or for one sent as either; the other
// side of a direct chat, which Telegram leaves out.
func (r *run) senderOf(out bool, from, peer tg.PeerClass) string {
	chat := peerAddress(peer)
	if out || chat == r.session.Address {
		return r.session.Address
	}
	if from != nil {
		return peerAddress(from)
	}
	return chat
}

// newMessage takes in a message sent.
func (r *run) newMessage(ctx context.Context, class tg.MessageClass) error {
	switch msg := class.(type) {
	case *tg.Message:
		return r.content(ctx, msg)
	case *tg.MessageService:
		return r.service(ctx, msg)
	}
	return nil // messageEmpty: no content
}

// content takes in something somebody said.
func (r *run) content(ctx context.Context, msg *tg.Message) error {
	chat, at := peerAddress(msg.PeerID), unix(msg.Date)
	if ok, err := r.admits(ctx, lineTraffic, chat, at, msg.ID); !ok || err != nil {
		return err
	}
	line, medium, kept, err := r.convert(ctx, msg)
	if err != nil {
		return err
	}
	if err := r.nameGroup(ctx, line); err != nil {
		return err
	}
	r.message(line, medium...)
	if r.history {
		if err := r.carried(ctx, msg); err != nil || r.request == "" {
			return err
		}
	} else {
		if set, reacted := msg.GetReactions(); reacted { // one the bridge missed, as it stands
			if err := r.reactionsNow(ctx, messageKey{chat, msg.ID}, set, touched(msg)); err != nil {
				return err
			}
		}
		r.newest(chat, msg.ID)
	}
	if r.m.now().Sub(at) < INDEX_KEPT {
		r.note(messageKey{chat, msg.ID}, kept)
	}
	return r.meets(ctx, line.SenderAddress, chat, msg.ID)
}

// nameGroup says a group's name on the rooms feed before the first message heard of it
// since the bridge started, for a consumer that names its conversations from there.
func (r *run) nameGroup(ctx context.Context, first WebhookMessage) error {
	chat := first.ConversationAddress
	if r.history || positive(chat) || first.ConversationBroadcast || first.ConversationName == "" || r.session.groupNamed(chat) {
		return nil
	}
	for up := r; up != nil; up = up.parent {
		for _, item := range up.items {
			if item.names == chat {
				return nil
			}
		}
	}
	at := len(r.items)
	if err := r.chatLine(ctx, WebhookRoom{Address: chat, Timestamp: first.Timestamp}, r.m.now()); err != nil {
		return err
	}
	r.items[at].names = chat
	r.then = append(r.then, func() { r.session.nameGroup(chat) })
	return nil
}

// newest moves the newest message of a chat, once it is written: what a chat too
// far behind is read back from (catchup.go).
func (r *run) newest(chat string, id int) {
	r.then = append(r.then, func() { r.m.newestIn(r.session, chat, id) })
}

// convert is a message as the wire carries it, the media it names, and what is
// remembered of it.
func (r *run) convert(ctx context.Context, msg *tg.Message) (line WebhookMessage, media []StreamMedium, kept indexed, err error) {
	chat, at := peerAddress(msg.PeerID), unix(msg.Date)
	f, err := r.factsOf(ctx, chat, at)
	if err != nil {
		return line, nil, kept, err
	}
	sender := r.senderOf(msg.Out, msg.FromID, msg.PeerID)
	if err := r.introduce(ctx, chat, msg.ID, sender); err != nil {
		return line, nil, kept, err
	}
	part := r.part(ctx, chat, msg)
	line = WebhookMessage{
		ExternalID: r.session.messageID(chat, msg.ID), ConversationAddress: chat,
		Content: part.content, Status: part.status, Timestamp: stamp(at),
	}
	r.author(ctx, &line, sender)
	if msg.PostAuthor != "" {
		line.SenderName = msg.PostAuthor
	}
	f.on(&line)
	if r.history {
		line.Status = with(line.Status, r.pastStatus(sender == r.session.Address, msg.ID, at))
		if edited, ok := msg.GetEditDate(); ok && !msg.EditHide {
			line.EditedAt = stamp(unix(edited))
		}
	} else if sender == r.session.Address {
		line.Status = with(line.Status, sentStatus(at))
	}
	r.envelope(ctx, chat, msg, &line.Content)
	return line, part.media, indexed{at: at, medium: part.medium, played: part.played, own: sender == r.session.Address, choices: part.choices, words: wordsOf(line.Content), said: true}, nil
}

// introduce makes sure the bridge knows who wrote a message in an admitted chat:
// a short update says only their number, so the message is read once to learn it.
func (r *run) introduce(ctx context.Context, chat string, id int, sender string) error {
	user, err := strconv.ParseInt(sender, 10, 64)
	if err != nil || sender == r.session.Address || user < 0 || r.users[user] != nil {
		return nil
	}
	if _, found, err := r.session.peers.get(ctx, sender); found || err != nil {
		return err
	}
	if _, err := r.messageAt(ctx, messageKey{chat, id}); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		r.m.log.Warn("a sender is not named", "session", r.session.key(), "chat", chat, "error", err)
	}
	return nil
}

// errNoMessage is a message Telegram no longer has.
var errNoMessage = errors.New("Telegram has no such message")

// messageAt reads one message from Telegram, meeting whom it names. A number out of a
// channel is the account's own whatever the chat, so another chat's message may answer
// for it, which is not the one asked for.
func (r *run) messageAt(ctx context.Context, at messageKey) (tg.MessageClass, error) {
	msgs, err := r.m.readMessages(ctx, r.session, at.chat, []int{at.id})
	if err != nil {
		return nil, err
	}
	r.name(msgs.GetUsers(), msgs.GetChats())
	for _, msg := range msgs.GetMessages() {
		switch msg := msg.(type) {
		case *tg.Message:
			if at == (messageKey{peerAddress(msg.PeerID), msg.ID}) {
				return msg, nil
			}
		case *tg.MessageService:
			if at == (messageKey{peerAddress(msg.PeerID), msg.ID}) {
				return msg, nil
			}
		}
	}
	return nil, errNoMessage
}

// readMessages reads messages of a chat by their ids, for a consumer or for
// intake: a short wait is sat out, a long one refused.
func (m *Manager) readMessages(ctx context.Context, session *Session, chat string, ids []int) (tg.ModifiedMessagesMessages, error) {
	api, err := session.api()
	if err != nil {
		return nil, err
	}
	wanted := make([]tg.InputMessageClass, len(ids))
	for i, id := range ids {
		wanted[i] = &tg.InputMessageID{ID: id}
	}
	var found tg.MessagesMessagesClass
	if err := m.limited(ctx, session, familyHistory, func(ctx context.Context) error {
		if !strings.HasPrefix(chat, "-100") {
			found, err = api.MessagesGetMessages(ctx, wanted)
			return err
		}
		channel, err := session.peers.channel(ctx, chat)
		if err != nil {
			return err
		}
		found, err = api.ChannelsGetMessages(ctx, &tg.ChannelsGetMessagesRequest{Channel: channel, ID: wanted})
		return err
	}); err != nil {
		return nil, err
	}
	msgs, ok := found.AsModified()
	if !ok {
		return nil, errNoMessage
	}
	return msgs, session.peers.meet(ctx, msgs.GetUsers(), msgs.GetChats())
}

// envelope puts on a part what a message says around what it says: what it
// answers and quotes, where it came from, whom it names. Telegram marks a reply to the
// account as a mention of it too, which here is a reply and no more: a mention is
// somebody the text names.
func (r *run) envelope(ctx context.Context, chat string, msg *tg.Message, content *MessageContent) {
	if reply, ok := msg.ReplyTo.(*tg.MessageReplyHeader); ok {
		in := chat
		if other, elsewhere := reply.GetReplyToPeerID(); elsewhere {
			in = peerAddress(other)
		}
		// a message that only stands in a topic names the topic, and answers nothing
		if reply.ReplyToMsgID != 0 && (!reply.ForumTopic || reply.ReplyToTopID != 0) {
			content.ReMessageID = r.session.messageID(in, reply.ReplyToMsgID)
		}
		if reply.QuoteText != "" {
			content.Quote = &Quote{Offset: reply.QuoteOffset}
			content.Quote.Text, content.Quote.Entities = r.words(reply.QuoteText, reply.QuoteEntities)
		}
	}
	if fwd, ok := msg.GetFwdFrom(); ok {
		content.Forwarded = true
		from := &ForwardedFrom{Name: fwd.FromName, Date: stamp(unix(fwd.Date))}
		if fwd.FromID != nil {
			from.Address = peerAddress(fwd.FromID)
			if name := r.nameOf(ctx, from.Address); name != "" {
				from.Name = name
			}
		}
		content.ForwardedFrom = from
	}
	if bot, ok := msg.GetViaBotID(); ok {
		content.ViaBot = userAddress(bot)
	}
	content.Mentions = r.mentions(ctx, content.Text, content.Entities)
}

// part is what a message says, by itself.
type part struct {
	content MessageContent
	media   []StreamMedium
	// Why a medium could not be named, nil when nothing is wrong with it.
	status map[string]any
	// What the index remembers (index.go).
	medium  string
	played  bool
	choices *InteractiveData
}

func dataPart(kind string, data any) MessageContent {
	return MessageContent{Version: "1", Type: "data", Kind: kind, Data: encoded(data)}
}

// encoded is one of the bridge's own shapes as JSON, which they all encode to.
func encoded(data any) []byte {
	raw, err := json.Marshal(data)
	if err != nil {
		panic(err)
	}
	return raw
}

// unsupportedPart is a message the bridge does not read, named by its kind.
func unsupportedPart(kind string) MessageContent {
	return dataPart("unsupported", map[string]string{"type": kind})
}

func reactionPart(emoji, action string) MessageContent {
	data := map[string]string{"action": action, "name": emoji}
	if !strings.HasPrefix(emoji, customEmoji) {
		data["unicode"] = emoji
	}
	return dataPart("reaction", data)
}

// part reads what a message holds.
func (r *run) part(ctx context.Context, chat string, msg *tg.Message) part {
	p := r.medium(ctx, chat, msg.ID, msg.Media)
	document := r.document(ctx, chat, msg)
	if document != nil && p.content.Type == "" && document.first != nil {
		p = *document.first
		p.media = nil // among the document's
	}
	if p.content.Type == "" {
		p.content = MessageContent{Version: "1", Type: "text", Kind: "text"}
	}
	p.content.Text, p.content.Entities = r.words(msg.Message, msg.Entities)
	p.choices = choicesOf(msg.ReplyMarkup)
	if document != nil {
		p.content.Text, p.content.Entities, p.content.Rich = document.text.String(), document.entities, document.said()
		p.media = append(p.media, document.media...)
		p.choices = document.choices.with(p.choices)
	}
	if p.choices != nil {
		if p.content.Type == "text" {
			said := p.content
			p.content = dataPart("interactive", p.choices)
			p.content.Text, p.content.Entities, p.content.Rich = said.Text, said.Entities, said.Rich
		} else {
			p.content.Interactive = p.choices
		}
	}
	if r.fileless && len(p.media) > 0 {
		p.media, p.status = nil, map[string]any{"errors": []string{errNotImported.Error()}}
		p.content.Rich.files(func(file *FilePayload) { file.URI = "" })
		if p.content.Type == "file" {
			p.content = mediaPlaceholder(p.content, *p.content.File)
		}
	}
	return p
}

// errNotImported is why a line of a pairing's history has no file.
var errNotImported = errors.New("media not imported: a pairing's history brings none")

// medium reads what a message carries beside its text: the zero part when that is
// nothing, or only the preview of a link the text holds.
func (r *run) medium(ctx context.Context, chat string, id int, class tg.MessageMediaClass) part {
	where := mediumSource{Chat: chat, Message: id}
	switch media := class.(type) {
	case nil, *tg.MessageMediaEmpty, *tg.MessageMediaWebPage:
		return part{}

	case *tg.MessageMediaPhoto:
		if _, once := media.GetTTLSeconds(); once {
			return part{content: unsupportedPart("viewOnce"), medium: "viewOnce"}
		}
		return photoPart(media.Photo, where)

	case *tg.MessageMediaDocument:
		if _, once := media.GetTTLSeconds(); once {
			return part{content: unsupportedPart("viewOnce"), medium: "viewOnce"}
		}
		return documentPart(media.Document, where)

	case *tg.MessageMediaGeo:
		if place := placeOf(media.Geo); place != nil {
			return part{content: dataPart("location", place), medium: "location"}
		}
	case *tg.MessageMediaGeoLive:
		if place := placeOf(media.Geo); place != nil {
			place.Live, place.Period = true, media.Period
			return part{content: dataPart("location", place), medium: "live"}
		}
	case *tg.MessageMediaVenue:
		if place := placeOf(media.Geo); place != nil {
			place.Name, place.Address = media.Title, media.Address
			return part{content: dataPart("location", place), medium: "location"}
		}

	case *tg.MessageMediaContact:
		card := parseVcard(strings.TrimSpace(media.FirstName+" "+media.LastName), media.Vcard)
		if len(card.Phones) == 0 && media.PhoneNumber != "" {
			card.Phones = []ContactPhone{{Phone: media.PhoneNumber}}
		}
		if card.Name.FirstName == "" && card.Name.LastName == "" {
			card.Name.FirstName, card.Name.LastName = media.FirstName, media.LastName
		}
		if media.UserID != 0 {
			card.Address = userAddress(media.UserID)
		}
		return part{content: dataPart("contacts", []ContactData{card}), medium: "contact"}

	case *tg.MessageMediaPoll:
		poll := PollData{Question: media.Poll.Question.Text, Options: pollOptions(media.Poll), Quiz: media.Poll.Quiz,
			Public: media.Poll.PublicVoters, Closed: media.Poll.Closed}
		if !media.Poll.MultipleChoice {
			poll.SelectableCount = 1
		}
		return part{content: dataPart("poll", poll), medium: pollMedium(media.Poll.ID)}

	case *tg.MessageMediaDice:
		return part{content: dataPart("dice", DiceData{Emoji: media.Emoticon, Value: media.Value}), medium: "dice"}

	case *tg.MessageMediaToDo:
		content := dataPart("checklist", r.checklist(media))
		return part{content: content, medium: "checklist:" + hashOf(content.Data)}

	case *tg.MessageMediaInvoice:
		_, paid := media.GetReceiptMsgID()
		content := dataPart("invoice", InvoiceData{
			Title: media.Title, Description: media.Description, Currency: media.Currency, Total: media.TotalAmount, Paid: paid,
		})
		return part{content: content, medium: "invoice:" + hashOf(content.Data)}

	case *tg.MessageMediaGame:
		return part{content: dataPart("game", GameData{
			Title: media.Game.Title, Description: media.Game.Description, ShortName: media.Game.ShortName,
		}), medium: "game"}

	case *tg.MessageMediaUnsupported:
		return part{content: unsupportedPart("unsupported"), medium: "unsupported"}
	}
	// giveaway, story, paidMedia, …: Telegram's own word for it
	kind := strings.TrimPrefix(class.TypeName(), "messageMedia")
	kind = strings.ToLower(kind[:1]) + kind[1:]
	return part{content: unsupportedPart(kind), medium: kind}
}

func hashOf(raw []byte) string {
	h := fnv.New64a()
	_, _ = h.Write(raw)
	return strconv.FormatUint(h.Sum64(), 16)
}

func pollMedium(id int64) string { return "poll:" + strconv.FormatInt(id, 10) }

func pollOptions(poll tg.Poll) []string {
	options := make([]string, 0, len(poll.Answers))
	for _, class := range poll.Answers {
		if answer, ok := class.(*tg.PollAnswer); ok {
			options = append(options, answer.Text.Text)
		}
	}
	return options
}

func placeOf(class tg.GeoPointClass) *LocationData {
	if point, ok := class.(*tg.GeoPoint); ok {
		return &LocationData{Latitude: point.Lat, Longitude: point.Long}
	}
	return nil
}

func (r *run) checklist(media *tg.MessageMediaToDo) ChecklistData {
	done := make(map[int]string, len(media.Completions))
	for _, tick := range media.Completions {
		done[tick.ID] = peerAddress(tick.CompletedBy)
	}
	list := ChecklistData{Title: media.Todo.Title.Text, Items: []ChecklistItem{}}
	for _, item := range media.Todo.List {
		by, ticked := done[item.ID]
		list.Items = append(list.Items, ChecklistItem{ID: item.ID, Title: item.Title.Text, Done: ticked, By: by})
	}
	return list
}

// gone is a medium Telegram no longer holds.
func gone(mime string) part {
	return part{
		content: mediaPlaceholder(MessageContent{}, FilePayload{MimeType: mime}),
		status:  map[string]any{"errors": []string{errGone.Error()}},
		medium:  "gone",
	}
}

// mediaPlaceholder is what a message carries for a medium there are no bytes of,
// around whatever else it says. A file part is a promise of bytes, which a consumer
// offers to open; with none to open it is a data part of its own kind, as the Cloud
// API and open-bsp-whatsmeow send it, and says what the medium was.
func mediaPlaceholder(content MessageContent, file FilePayload) MessageContent {
	file.URI = ""
	content.Version, content.Type, content.Kind = "1", "data", "media_placeholder"
	content.Data, content.File = json.RawMessage("{}"), &file
	return content
}

func filePart(kind string, file FilePayload, source mediumSource, medium string) part {
	held := StreamMedium{ID: randomID(), MimeType: file.MimeType, Name: file.Name, Size: file.Size, Source: source}
	file.URI = held.uri()
	return part{
		content: MessageContent{Version: "1", Type: "file", Kind: kind, File: &file},
		media:   []StreamMedium{held}, medium: medium,
	}
}

func photoPart(class tg.PhotoClass, where mediumSource) part {
	photo, ok := class.(*tg.Photo)
	if !ok {
		return gone("image/jpeg")
	}
	size, bytes := largest(photo.Sizes)
	if size == "" {
		return gone("image/jpeg")
	}
	where.Kind, where.ID, where.AccessHash = "photo", photo.ID, photo.AccessHash
	where.FileReference, where.DC, where.Size = photo.FileReference, photo.DCID, size
	return filePart("image", FilePayload{MimeType: "image/jpeg", Size: int64(bytes)}, where, "photo:"+strconv.FormatInt(photo.ID, 10))
}

// largest is a photo's largest size, by its bytes: the one a progressive JPEG has
// once whole, and never a thumbnail that came inside the update.
func largest(sizes []tg.PhotoSizeClass) (kind string, bytes int) {
	for _, class := range sizes {
		switch size := class.(type) {
		case *tg.PhotoSize:
			if size.Size > bytes {
				kind, bytes = size.Type, size.Size
			}
		case *tg.PhotoSizeProgressive:
			if n := len(size.Sizes); n > 0 && size.Sizes[n-1] > bytes {
				kind, bytes = size.Type, size.Sizes[n-1]
			}
		}
	}
	return kind, bytes
}

func documentPart(class tg.DocumentClass, where mediumSource) part {
	document, ok := class.(*tg.Document)
	if !ok {
		return gone("application/octet-stream")
	}
	where.Kind, where.ID, where.AccessHash = "document", document.ID, document.AccessHash
	where.FileReference, where.DC = document.FileReference, document.DCID
	file := FilePayload{MimeType: clean(document.MimeType), Size: document.Size}
	kind, sticker, animated := "document", false, false
	for _, class := range document.Attributes {
		switch attribute := class.(type) {
		case *tg.DocumentAttributeFilename:
			file.Name = clean(attribute.FileName)
		case *tg.DocumentAttributeAudio:
			kind, file.Voice = "audio", attribute.Voice
		case *tg.DocumentAttributeVideo:
			kind, file.Round = "video", attribute.RoundMessage
		case *tg.DocumentAttributeAnimated:
			animated = true
		case *tg.DocumentAttributeSticker, *tg.DocumentAttributeCustomEmoji:
			sticker = true
		}
	}
	switch {
	case sticker:
		kind, file.Round, file.Voice = "sticker", false, false
	case animated:
		kind, file.Animation = "video", true
	}
	p := filePart(kind, file, where, "document:"+strconv.FormatInt(document.ID, 10))
	p.played = file.Voice || file.Round
	return p
}

// choicesOf is what a bot's message offers, nil when it offers nothing.
func choicesOf(class tg.ReplyMarkupClass) *InteractiveData {
	var choices InteractiveData
	switch markup := class.(type) {
	case *tg.ReplyInlineMarkup:
		choices.Form = "inline_keyboard"
		for row, buttons := range markup.Rows {
			for _, button := range buttons.Buttons {
				choices.offer(button.Text, button.Type, row)
			}
		}
	case *tg.ReplyKeyboardMarkup:
		choices.Form = "reply_keyboard"
		for row, buttons := range markup.Rows {
			for _, button := range buttons.Buttons {
				switch kind := button.Type.(type) {
				case nil, *tg.ButtonTypeDefault:
					choices.Options = append(choices.Options, InteractiveOption{ID: button.Text, Title: button.Text, Row: row})
				case *tg.ButtonTypeSimpleWebView:
					choices.Links = append(choices.Links, InteractiveLink{Title: button.Text, URL: kind.URL, Row: row})
				default:
					choices.Links = append(choices.Links, InteractiveLink{
						Title: button.Text, Action: buttonAction(kind.TypeName(), "buttonType"), Row: row,
					})
				}
			}
		}
	}
	if len(choices.Options) == 0 && len(choices.Links) == 0 {
		return nil
	}
	return &choices
}

// offer adds an inline button to what a message offers.
func (c *InteractiveData) offer(title string, class tg.InlineButtonTypeClass, row int) {
	link := func(action, url string) {
		c.Links = append(c.Links, InteractiveLink{Title: title, Action: action, URL: url, Row: row})
	}
	switch kind := class.(type) {
	case *tg.InlineButtonTypeCallback:
		c.Options = append(c.Options, InteractiveOption{ID: callbackID(kind.Data), Title: title, Row: row})
	case *tg.InlineButtonTypeURL:
		link("", kind.URL)
	case *tg.InlineButtonTypeURLAuth:
		link("", kind.URL)
	case *tg.InlineButtonTypeWebView:
		link("", kind.URL)
	case nil:
	default:
		link(buttonAction(kind.TypeName(), "inlineButtonType"), "")
	}
}

// with is what a document's own buttons and the keyboard under its message offer
// together, the keyboard's rows after its own. What a keyboard in the place of the
// phone's offers, a text of its own says: beside buttons it is no option to press.
func (c InteractiveData) with(under *InteractiveData) *InteractiveData {
	if len(c.Options) == 0 && len(c.Links) == 0 {
		return under
	}
	if under == nil {
		return &c
	}
	after := 0
	for _, option := range c.Options {
		after = max(after, option.Row+1)
	}
	for _, link := range c.Links {
		after = max(after, link.Row+1)
	}
	for _, option := range under.Options {
		if option.Row += after; under.Form == c.Form {
			c.Options = append(c.Options, option)
		} else {
			c.Links = append(c.Links, InteractiveLink{Title: option.Title, Action: "text", Row: option.Row})
		}
	}
	for _, link := range under.Links {
		link.Row += after
		c.Links = append(c.Links, link)
	}
	return &c
}

// buttonAction is what a button that needs Telegram's own app does, in Telegram's
// word: `requestPhone`, `switchInline`, `buy`.
func buttonAction(kind, prefix string) string {
	kind = strings.TrimPrefix(kind, prefix)
	return strings.ToLower(kind[:1]) + kind[1:]
}

// sameChoices is whether two messages offer the same.
func sameChoices(a, b *InteractiveData) bool {
	left, _ := json.Marshal(a)
	right, _ := json.Marshal(b)
	return string(left) == string(right)
}

// vcardUnescape reads a vCard text value back: each backslash pair is one
// character.
var vcardUnescape = strings.NewReplacer(`\\`, `\`, `\n`, "\n", `\N`, "\n", `\,`, ",", `\;`, ";")

// parseVcard reads the fields a contact part carries out of a vCard: its name, and
// every phone with its first type. A property may carry a group's prefix
// (`item1.TEL`, the shape an iPhone gives a labelled line), which names nothing.
func parseVcard(name, vcard string) ContactData {
	var contact ContactData
	contact.Name.FormattedName = name
	for line := range strings.Lines(vcard) {
		key, value, found := strings.Cut(strings.TrimRight(line, "\r\n"), ":")
		if !found {
			continue
		}
		property, params, _ := strings.Cut(key, ";")
		if _, grouped, ok := strings.Cut(property, "."); ok {
			property = grouped
		}
		switch strings.ToUpper(property) {
		case "FN":
			if contact.Name.FormattedName == "" {
				contact.Name.FormattedName = vcardUnescape.Replace(value)
			}
		case "TEL":
			phone := ContactPhone{Phone: vcardUnescape.Replace(value)}
			for param := range strings.SplitSeq(params, ";") {
				if k, v, _ := strings.Cut(param, "="); strings.EqualFold(k, "TYPE") && phone.Type == "" {
					phone.Type = v
				}
			}
			contact.Phones = append(contact.Phones, phone)
		}
	}
	return contact
}

// ephemeral takes in what a bot shows the account alone inside a chat, which is no
// message of the chat's: named, with its words.
func (r *run) ephemeral(ctx context.Context, msg tg.EphemeralMessage) error {
	chat, at := peerAddress(msg.PeerID), unix(msg.Date)
	if ok, err := r.admits(ctx, lineTraffic, chat, at, 0); !ok || err != nil {
		return err
	}
	f, err := r.factsOf(ctx, chat, at)
	if err != nil {
		return err
	}
	content := unsupportedPart("ephemeral")
	content.Text, content.Entities = r.words(msg.Message, msg.Entities)
	line := WebhookMessage{
		ExternalID: fmt.Sprintf("tgd.%s.%s.e%d", r.session.Address, chat, msg.ID), ConversationAddress: chat,
		Content: content, Timestamp: stamp(at),
	}
	r.author(ctx, &line, r.senderOf(msg.Out, msg.FromID, msg.PeerID))
	f.on(&line)
	r.message(line)
	return nil
}
