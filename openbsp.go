package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"strconv"
	"strings"
	"time"
)

// The shapes the bridge delivers (CONTRACT.md): OpenBSP's connector webhook's,
// as open-bsp-whatsmeow posts them, plus what Telegram says and WhatsApp does
// not. A consumer of both bridges reads one shape.

// WebhookBatch is a stream item of type "batch": the traffic of one session.
type WebhookBatch struct {
	// The session the batch is of, `<address>@<owner>`.
	Session             string `json:"session,omitempty"`
	OrganizationAddress string `json:"organization_address"`
	// True on a history request's batches and on a history page, so a consumer's
	// automation skips them; never on live traffic.
	History bool `json:"history,omitempty"`
	// The history request a history batch answers (historyrequest.go).
	Request  string           `json:"request,omitempty"`
	Messages []WebhookMessage `json:"messages,omitempty"`
	Statuses []WebhookStatus  `json:"statuses,omitempty"`
	Contacts []WebhookContact `json:"contacts,omitempty"`
	Rooms    []WebhookRoom    `json:"rooms,omitempty"`
	Edits    []WebhookEdit    `json:"edits,omitempty"`
	Revokes  []WebhookRevoke  `json:"revokes,omitempty"`
	Typing   []WebhookTyping  `json:"typing,omitempty"`
	// Chats the session's rule refuses, announced so its consumer can offer to
	// watch them (chats.go): content-free, never a message or a sender.
	ChatSeen []ChatSeen `json:"chat_seen,omitempty"`
}

// WebhookTyping is a chat's typing state as Telegram reports it: somebody began
// writing ("composing", with media "audio" while recording a voice note) or
// stopped ("paused"). It names a chat and a writer, never a message, and the
// timestamp is when the bridge heard it: the wire carries none.
type WebhookTyping struct {
	ConversationAddress string `json:"conversation_address"`
	SenderAddress       string `json:"sender_address"`
	State               string `json:"state"`
	Media               string `json:"media,omitempty"`
	Timestamp           string `json:"timestamp"`
}

// WebhookRoom is a chat's line about itself, a group's, a channel's or a direct
// chat's: a change as Telegram announced it, in WhatsApp's fields where the
// meaning is the same.
//
// A group's change: Renamed marks Name as the title just set and Was the one
// before, when the bridge knew it; Created a chat just made, its founding
// members Joined. Joined were added or came in, Left went out or were taken
// out, Promoted and Demoted gained or lost an admin seat. By made the change:
// absent when the joiner came in by themselves (Reason "invite", by a link;
// "approved", their request granted). Description is the chat's about text, ""
// when deleted; Announce whether only admins may send, Locked whether only
// admins may edit the chat's info, Disappearing the message timer in seconds (0
// is off), Approval whether joining needs an admin's yes. InviteLink is the
// chat's link as it now stands. Linked and Unlinked are chats tied to this one
// or cut from it, Type "discussion" for a channel's group and its group's
// channel. Picture is "set" or "removed". Moved is a group's upgrade: Telegram
// gives a basic group a new id, and the line comes on both. Unknown names, by
// Telegram's own word, a change the bridge does not read, so none passes in
// silence.
//
// Pinned is a message pinned in the chat for everyone in it, false when it is
// unpinned. Message names the message a pin is of: its external id. Call is a
// call in the chat. View is how the account's own app shows the chat; nobody
// else in it sees that.
//
// Timestamp is when the change happened. Muted and Archived are the chat's
// marks then, as on a message, on every line but the one that archives or mutes
// the chat or lifts it: that line is the news of the silence, and a silenced
// line would hide it. A line carries what the chat's messages say of it:
// Members, how many are in it; Admin, the account an admin there; Community, the name
// of the community it belongs to; Broadcast, a channel.
type WebhookRoom struct {
	Address      string        `json:"address"`
	Name         string        `json:"name,omitempty"`
	Renamed      bool          `json:"renamed,omitempty"`
	Was          string        `json:"was,omitempty"`
	Created      bool          `json:"created,omitempty"`
	Joined       []groupMember `json:"joined,omitempty"`
	Left         []groupMember `json:"left,omitempty"`
	Promoted     []groupMember `json:"promoted,omitempty"`
	Demoted      []groupMember `json:"demoted,omitempty"`
	By           *groupMember  `json:"by,omitempty"`
	Reason       string        `json:"reason,omitempty"`
	Description  *string       `json:"description,omitempty"`
	Announce     *bool         `json:"announce,omitempty"`
	Locked       *bool         `json:"locked,omitempty"`
	Disappearing *uint32       `json:"disappearing,omitempty"`
	Approval     *bool         `json:"approval,omitempty"`
	InviteLink   *string       `json:"invite_link,omitempty"`
	Linked       []roomLink    `json:"linked,omitempty"`
	Unlinked     []roomLink    `json:"unlinked,omitempty"`
	Moved        *roomMove     `json:"moved,omitempty"`
	Picture      string        `json:"picture,omitempty"`
	Unknown      []string      `json:"unknown,omitempty"`
	Pinned       *bool         `json:"pinned,omitempty"`
	Message      string        `json:"message,omitempty"`
	Call         *roomCall     `json:"call,omitempty"`
	View         *roomView     `json:"view,omitempty"`
	Timestamp    string        `json:"timestamp,omitempty"`
	Muted        bool          `json:"muted,omitempty"`
	Archived     bool          `json:"archived,omitempty"`
	Members      int           `json:"members,omitempty"`
	Admin        bool          `json:"admin,omitempty"`
	Community    string        `json:"community,omitempty"`
	Broadcast    bool          `json:"broadcast,omitempty"`
	Username     string        `json:"username,omitempty"`
	// What a service message named in Unknown holds, by Telegram's own words for it.
	Service map[string]any `json:"service,omitempty"`
}

// groupMember is a person as a room line or a roster names them.
type groupMember struct {
	Address string `json:"address"`
	Name    string `json:"name,omitempty"`
	Admin   bool   `json:"admin,omitempty"`
}

// roomLink is another chat tied to this one.
type roomLink struct {
	Address string `json:"address"`
	Name    string `json:"name,omitempty"`
	Type    string `json:"type,omitempty"`
}

// roomMove is a group's upgrade: To on the line of the id it leaves, From on
// the line of the one it takes.
type roomMove struct {
	To   string `json:"to,omitempty"`
	From string `json:"from,omitempty"`
}

// roomCall is a call as the chat saw it: State started, scheduled, ended,
// missed or rejected; Kind audio or video; Seconds from its answer to its end.
type roomCall struct {
	State   string `json:"state"`
	Kind    string `json:"kind,omitempty"`
	Seconds int    `json:"seconds,omitempty"`
}

// roomView is the account's own view of a chat, each field present only when it
// moved: archived, muted (Until when the mute ends, if it does), pinned to the
// top, read or unread, cleared, the peer blocked, and the chat folders it was
// put in or taken from.
type roomView struct {
	Archived *bool       `json:"archived,omitempty"`
	Muted    *bool       `json:"muted,omitempty"`
	Until    string      `json:"until,omitempty"`
	Pinned   *bool       `json:"pinned,omitempty"`
	Read     *bool       `json:"read,omitempty"`
	Cleared  bool        `json:"cleared,omitempty"`
	Blocked  *bool       `json:"blocked,omitempty"`
	Labels   *roomLabels `json:"labels,omitempty"`
}

type roomLabels struct {
	Added   []string `json:"added,omitempty"`
	Removed []string `json:"removed,omitempty"`
}

type WebhookMessage struct {
	ExternalID string `json:"external_id"`
	// The chat itself, by Telegram's marked id (mapping.ChatAddress).
	ConversationAddress string `json:"conversation_address"`
	// Who wrote the message: a user's id, a channel's marked id, or the
	// account's own number when the account did.
	SenderAddress string `json:"sender_address,omitempty"`
	// Who the addresses are, denormalized onto every message: SenderName is what
	// this account calls the author, ConversationName the chat's title or a
	// direct chat's peer's name.
	SenderName     string `json:"sender_name,omitempty"`
	SenderUsername string `json:"sender_username,omitempty"`
	// The author's phone, when Telegram shows it to this account, as digits with no +,
	// and whether they are a bot.
	SenderPhone      string `json:"sender_phone,omitempty"`
	SenderBot        bool   `json:"sender_bot,omitempty"`
	ConversationName string `json:"conversation_name,omitempty"`
	// SenderName is the account's own word for the author: they are in its
	// address book, and Telegram names them as the account saved them.
	SenderSaved bool `json:"sender_saved,omitempty"`
	// The author's profile photo, so that a consumer knows when it changed
	// without a read.
	SenderPicture *senderPicture `json:"sender_picture,omitempty"`
	// What a message says of its chat when it arrived: how many members it has,
	// whether the account is its creator or an admin there, the name of the community
	// it belongs to, and whether it is a broadcast channel, the fact a rule's
	// watch_only.broadcast judges.
	ConversationMembers   int    `json:"conversation_members,omitempty"`
	ConversationAdmin     bool   `json:"conversation_admin,omitempty"`
	ConversationCommunity string `json:"conversation_community,omitempty"`
	ConversationBroadcast bool   `json:"conversation_broadcast,omitempty"`
	// The chat's public @handle, which anybody opens it by; empty for a private one.
	ConversationUsername string         `json:"conversation_username,omitempty"`
	Content              MessageContent `json:"content"`
	// When it was last edited, on a message of the past: live, an edit is a line of
	// its own.
	EditedAt string `json:"edited_at,omitempty"`
	// Omitted for live messages; explicit for history and for the account's own,
	// so that a consumer's automation leaves them alone.
	Status    map[string]any `json:"status,omitempty"`
	Timestamp string         `json:"timestamp"`
	// The chat's marks when this message arrived, the account's own mute and
	// archive. Live traffic only.
	Muted    bool `json:"muted,omitempty"`
	Archived bool `json:"archived,omitempty"`
}

// senderPicture names an author's profile photo by Telegram's id, and who is
// shown it.
type senderPicture struct {
	ID         string            `json:"id"`
	Visibility pictureVisibility `json:"visibility"`
}

// pictureVisibility says whose photo a person's is: Personal, one this account
// set for them, which nobody else sees; Min, taken from an update that carries
// less than Telegram knows; Contact and Mutual, whether the account has them in
// its address book, and they it. A photo is public only when it is none of the
// account's own making.
type pictureVisibility struct {
	Personal bool `json:"personal"`
	Min      bool `json:"min"`
	Contact  bool `json:"contact"`
	Mutual   bool `json:"mutual"`
}

type WebhookStatus struct {
	ExternalID          string         `json:"external_id"`
	ConversationAddress string         `json:"conversation_address"`
	Status              map[string]any `json:"status"`
	// The status speaks for every earlier message of its kind in its chat as
	// well: Telegram says how far a chat is read, not which message.
	UpTo bool `json:"up_to,omitempty"`
	// Who read or played it: the account itself, on another of its devices, or the
	// other side of a direct chat. Empty when a group's member did, whom Telegram does
	// not name.
	By string `json:"by,omitempty"`
}

// WebhookContact is a person's line on the contacts feed: their name and
// @handle, or their profile.
type WebhookContact struct {
	Address string         `json:"address"`
	Extra   map[string]any `json:"extra,omitempty"`
}

// WebhookEdit is a message as it now stands. An edit is an event of its own, so
// it carries the chat's facts and marks as a message does.
type WebhookEdit struct {
	ExternalID          string       `json:"external_id,omitempty"`
	OriginalMessageID   string       `json:"original_message_id"`
	ConversationAddress string       `json:"conversation_address,omitempty"`
	SenderAddress       string       `json:"sender_address,omitempty"`
	ConversationName    string       `json:"conversation_name,omitempty"`
	Text                string       `json:"text"`
	Entities            []TextEntity `json:"entities,omitempty"`
	Mentions            []Mention    `json:"mentions,omitempty"`
	// The medium, when the edit changed it, fetched as any.
	File *FilePayload `json:"file,omitempty"`
	// The choices the message now offers.
	Interactive *InteractiveData `json:"interactive,omitempty"`
	// The document the message now is, its media fetched as any.
	Rich                  *RichDocument `json:"rich,omitempty"`
	Timestamp             string        `json:"timestamp"`
	Muted                 bool          `json:"muted,omitempty"`
	Archived              bool          `json:"archived,omitempty"`
	ConversationMembers   int           `json:"conversation_members,omitempty"`
	ConversationAdmin     bool          `json:"conversation_admin,omitempty"`
	ConversationCommunity string        `json:"conversation_community,omitempty"`
	ConversationBroadcast bool          `json:"conversation_broadcast,omitempty"`
	ConversationUsername  string        `json:"conversation_username,omitempty"`
}

// WebhookRevoke is a message deleted. ConversationAddress is null when Telegram
// named only the message's id and the bridge's index of admitted messages has
// no such one (API.md, revokes.chatless).
type WebhookRevoke struct {
	ExternalID          string  `json:"external_id,omitempty"`
	OriginalMessageID   string  `json:"original_message_id"`
	ConversationAddress *string `json:"conversation_address"`
	Timestamp           string  `json:"timestamp"`
}

// MessageContent is a v1 content Part: TextPart (type "text", kinds
// text/reaction), FilePart (type "file", Text carries the caption), or DataPart
// (type "data", payload in Data). A message the bridge cannot read is the
// DataPart kind "unsupported", Data {type} naming its kind.
//
// Outbound, three data kinds act on a message already sent rather than carrying
// content of their own, each naming its referent in ReMessageID: "reaction"
// (Data {action, unicode}: a removal is the empty reaction), "edit" (the
// replacement body in Text) and "revoke".
type MessageContent struct {
	Version string          `json:"version"`
	Type    string          `json:"type"`
	Kind    string          `json:"kind"`
	Text    string          `json:"text,omitempty"`
	File    *FilePayload    `json:"file,omitempty"`
	Data    json.RawMessage `json:"data,omitempty"`
	// The text's formatting (API.md, Formatting). Outbound, nil and empty differ:
	// none is a text read as markdown, an empty list a plain one.
	Entities      []TextEntity     `json:"entities,omitempty"`
	ReMessageID   string           `json:"re_message_id,omitempty"`
	Quote         *Quote           `json:"quote,omitempty"`
	Forwarded     bool             `json:"forwarded,omitempty"`
	ForwardedFrom *ForwardedFrom   `json:"forwarded_from,omitempty"`
	ViaBot        string           `json:"via_bot,omitempty"`
	Mentions      []Mention        `json:"mentions,omitempty"`
	Interactive   *InteractiveData `json:"interactive,omitempty"`
	// The document the message is, laid out over its text (rich.go).
	Rich *RichDocument `json:"rich,omitempty"`
}

// withoutURIs is the content with no file's address, which is the bridge's own and new
// each time it reads the same message.
func (c MessageContent) withoutURIs() MessageContent {
	if c.File != nil {
		file := *c.File
		file.URI, c.File = "", &file
	}
	if c.Rich != nil {
		c.Rich = c.Rich.copied()
		c.Rich.files(func(file *FilePayload) { file.URI = "" })
	}
	return c
}

// TextEntity is one stretch of a text's formatting, offsets and lengths in
// UTF-16 code units, as Telegram counts them.
type TextEntity struct {
	Type      string `json:"type"`
	Offset    int    `json:"offset"`
	Length    int    `json:"length"`
	URL       string `json:"url,omitempty"`
	Address   string `json:"address,omitempty"`
	Language  string `json:"language,omitempty"`
	ID        string `json:"id,omitempty"`
	Date      string `json:"date,omitempty"`
	Collapsed bool   `json:"collapsed,omitempty"`
}

// Quote is the part of the message replied to that a reply quotes.
type Quote struct {
	Text     string       `json:"text"`
	Entities []TextEntity `json:"entities,omitempty"`
	Offset   int          `json:"offset"`
}

// ForwardedFrom is where a forwarded message came from: the person or the
// channel when Telegram says, else only the name its author hides behind.
type ForwardedFrom struct {
	Address string `json:"address,omitempty"`
	Name    string `json:"name,omitempty"`
	Date    string `json:"date,omitempty"`
}

// Mention is a person a text names, by address, or by Username when Telegram
// says only their @handle. Name is the text that names them.
type Mention struct {
	Address  string `json:"address,omitempty"`
	AgentID  string `json:"agent_id,omitempty"`
	Name     string `json:"name,omitempty"`
	Username string `json:"username,omitempty"`
}

// LocationData is a place (DataPart kind "location"), Live and Period (seconds)
// on one its sender shares as they move.
type LocationData struct {
	Latitude  float64 `json:"latitude"`
	Longitude float64 `json:"longitude"`
	Name      string  `json:"name,omitempty"`
	Address   string  `json:"address,omitempty"`
	Live      bool    `json:"live,omitempty"`
	Period    int     `json:"period,omitempty"`
}

// PollData is a poll as its author wrote it (DataPart kind "poll").
// SelectableCount is how many options one voter may pick, 0 meaning any number
// of them. Public is one that names its voters, Closed one that takes no more votes.
type PollData struct {
	Question        string   `json:"question"`
	Options         []string `json:"options"`
	SelectableCount uint32   `json:"selectable_count"`
	Quiz            bool     `json:"quiz,omitempty"`
	Public          bool     `json:"public,omitempty"`
	Closed          bool     `json:"closed,omitempty"`
}

// PollVoteData is one voter's choice on a poll (DataPart kind "poll_vote", its
// re_message_id the poll). It replaces that voter's earlier choice; Selected empty is
// the vote withdrawn. Results is the poll as it stands with this vote counted.
type PollVoteData struct {
	Question string       `json:"question"`
	Selected []string     `json:"selected"`
	Results  []PollResult `json:"results,omitempty"`
}

// PollTallyData is what a poll that names nobody says of its votes: how many each
// option has (DataPart kind "poll_tally", its re_message_id the poll). It is nobody's
// vote, so it has no sender and no selection.
type PollTallyData struct {
	Question string       `json:"question"`
	Results  []PollResult `json:"results"`
	Closed   bool         `json:"closed,omitempty"`
}

// PollResult is one option's tally: how many picked it, and who, by address, of those
// Telegram names. Voters is shorter than Votes says when it does not name them all.
type PollResult struct {
	Option string   `json:"option"`
	Votes  int      `json:"votes"`
	Voters []string `json:"voters"`
}

// DiceData is a dice thrown (DataPart kind "dice"): Telegram's animated emoji
// whose value its server draws.
type DiceData struct {
	Emoji string `json:"emoji"`
	Value int    `json:"value"`
}

// ChecklistData is a checklist as it stands (DataPart kind "checklist").
type ChecklistData struct {
	Title string          `json:"title"`
	Items []ChecklistItem `json:"items"`
}

// ChecklistItem is one line of a checklist, By who ticked it.
type ChecklistItem struct {
	ID    int    `json:"id"`
	Title string `json:"title"`
	Done  bool   `json:"done"`
	By    string `json:"by,omitempty"`
}

// InvoiceData is a bot's request for a payment (DataPart kind "invoice"), Total
// in the currency's smallest unit.
type InvoiceData struct {
	Title       string `json:"title"`
	Description string `json:"description,omitempty"`
	Currency    string `json:"currency"`
	Total       int64  `json:"total"`
	Paid        bool   `json:"paid"`
}

// GameData is a bot's game (DataPart kind "game").
type GameData struct {
	Title       string `json:"title"`
	Description string `json:"description,omitempty"`
	ShortName   string `json:"short_name"`
}

// ContactData mirrors the Cloud API contacts object (subset).
type ContactData struct {
	Name   ContactName    `json:"name"`
	Phones []ContactPhone `json:"phones,omitempty"`
	// The person's user id, when they are on Telegram.
	Address string `json:"address,omitempty"`
}

type ContactName struct {
	FormattedName string `json:"formatted_name"`
	FirstName     string `json:"first_name,omitempty"`
	LastName      string `json:"last_name,omitempty"`
	MiddleName    string `json:"middle_name,omitempty"`
	Prefix        string `json:"prefix,omitempty"`
	Suffix        string `json:"suffix,omitempty"`
}

type ContactPhone struct {
	Phone string `json:"phone"`
	Type  string `json:"type,omitempty"`
}

// FilePayload describes a medium. A FilePart always carries a URI; a
// media_placeholder carries the same struct with the URI omitted, which is the
// whole of what it is saying. Voice is a voice note, Round a round video,
// Animation a GIF.
type FilePayload struct {
	MimeType  string `json:"mime_type"`
	URI       string `json:"uri,omitempty"`
	Name      string `json:"name,omitempty"`
	Size      int64  `json:"size,omitempty"`
	Voice     bool   `json:"voice,omitempty"`
	Round     bool   `json:"round,omitempty"`
	Animation bool   `json:"animation,omitempty"`
}

// SessionEvent is a lifecycle word (API.md, Lifecycle words), a stream item of
// type "event". It names its session as a batch does, by the owner and the
// address too, and by contract 1's name for the owner.
//
// ID is the word's own, the same however often it is delivered, and Timestamp when it
// was said: a word carries nothing else to tell it from another alike, or an old one
// from a new.
type SessionEvent struct {
	ID             string `json:"id"`
	Timestamp      string `json:"timestamp"`
	Event          string `json:"event"`
	Session        string `json:"session"`
	Owner          string `json:"owner"`
	OrganizationID string `json:"organization_id"`
	Address        string `json:"address"`
	// Empty for a shared account; set for a member's personal one.
	AgentID string         `json:"agent_id,omitempty"`
	Extra   map[string]any `json:"extra,omitempty"`
}

// OpenBSP is the HTTP client push sessions post through, to the receiver's two
// functions: telegram-webhook (traffic and its media) and telegram-management
// (lifecycle words). They are open-bsp-whatsmeow's `whatsapp-web-webhook` and
// `whatsapp-web-management` with this platform's name in the place of that one's: a
// receiver written for that bridge takes this one's posts with nothing else changed.
//
// The receiver is per session: each posts to the base its pairing named
// (webhook_url), and OPENBSP_URL is what one that named none falls back to. at
// derives the client a session posts through.
type OpenBSP struct {
	baseURL string
	token   string
	http    *http.Client
	// Media are sized in megabytes where the posts above are in kilobytes, so they
	// have a deadline by their size instead of one flat timeout to suit both.
	mediaHTTP *http.Client
}

// Where an item is posted, by what it is, a batch or a word, and where the media it
// names are.
const (
	webhookPath       = "/telegram-webhook"
	mediaPath         = webhookPath + "/media"
	sessionEventsPath = "/telegram-management/sessions/events"
)

func NewOpenBSP(cfg *Config) *OpenBSP {
	return &OpenBSP{
		baseURL:   cfg.OpenBSPURL,
		token:     cfg.BridgeToken,
		http:      &http.Client{Timeout: 30 * time.Second, CheckRedirect: followNone},
		mediaHTTP: &http.Client{CheckRedirect: followNone},
	}
}

// followNone makes a redirect the receiver's answer, and no success: followed, most
// are asked again with a GET, whose 200 says nothing of what was posted, and any would
// carry the token to an address nobody named.
func followNone(*http.Request, []*http.Request) error {
	return http.ErrUseLastResponse
}

// at is the client a session posts through: this one, or a copy aimed at base when
// its pairing named a receiver. The token and the connections are shared.
func (o *OpenBSP) at(base string) *OpenBSP {
	if base == "" {
		return o
	}
	aimed := *o
	aimed.baseURL = base
	return &aimed
}

// Base is where this client posts, which a relative media_url resolves against: the
// consumer that sent it is the one posted to.
func (o *OpenBSP) Base() string {
	return o.baseURL
}

// ResponseError is a receiver that answered, and not with a success: Status is what
// tells a refusal from what may clear (deliveryVerdict), RetryAfter how long it asks to
// be left alone, 0 when it does not say. Reason is what it said of a medium, which ends
// up in the message's status.errors.
type ResponseError struct {
	Path       string
	Status     int
	Reason     string
	RetryAfter time.Duration
}

// RETRY_AFTER_MAX is the longest a receiver's Retry-After is taken for: what is owed is
// tried, and let go past its window, at least this often.
const RETRY_AFTER_MAX = time.Hour

// answered reads a receiver's answer that is no success.
func answered(path string, resp *http.Response) *ResponseError {
	e := &ResponseError{Path: path, Status: resp.StatusCode}
	raw := resp.Header.Get("Retry-After")
	if seconds, err := strconv.Atoi(raw); err == nil {
		e.RetryAfter = time.Duration(seconds) * time.Second
	} else if at, err := http.ParseTime(raw); err == nil {
		e.RetryAfter = time.Until(at)
	}
	e.RetryAfter = min(max(e.RetryAfter, 0), RETRY_AFTER_MAX)
	return e
}

func (e *ResponseError) Error() string {
	if e.Path == mediaPath {
		return fmt.Sprintf("media upload responded %d: %s", e.Status, e.Reason)
	}
	return fmt.Sprintf("openbsp %s responded %d", e.Path, e.Status)
}

func (o *OpenBSP) post(ctx context.Context, client *http.Client, path, contentType string, body io.Reader, size int64) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(o.baseURL, "/")+path, body)
	if err != nil {
		return nil, err
	}
	req.ContentLength = size
	req.Header.Set("Authorization", "Bearer "+o.token)
	req.Header.Set("Content-Type", contentType)
	return client.Do(req)
}

func (o *OpenBSP) postJSON(ctx context.Context, path string, payload []byte) error {
	resp, err := o.post(ctx, o.http, path, "application/json", bytes.NewReader(payload), int64(len(payload)))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return answered(path, resp)
	}
	return nil
}

// quoteEscaper escapes a filename for a Content-Disposition, as multipart's own
// CreateFormFile does.
var quoteEscaper = strings.NewReplacer("\\", "\\\\", `"`, "\\\"", "\r", "%0D", "\n", "%0A")

// Medium is a file on its way to a push session's receiver, Size bytes of Body: a
// message's, or a profile's picture. Session is whose it is, by its key and its number.
// Folder is the receiver's, pictureFolder or none: a profile holds its picture, where a
// message holds its media, and the receiver keeps each while its holder does.
type Medium struct {
	Session  string
	Folder   string
	Name     string
	MimeType string
	Body     io.Reader
	Size     int64
}

const pictureFolder = "pictures"

// moving is a body that says each time some of it is asked for, and each time it is
// there.
type moving struct {
	io.Reader
	moved func()
}

func (r moving) Read(into []byte) (int, error) {
	r.moved()
	defer r.moved()
	return r.Reader.Read(into)
}

// offered is a body as a receiver takes it: it is let go once it takes nothing for
// UPLOAD_STALL, and once it has all of it, given answer to say so. What Telegram takes to
// hand over the next part is not the receiver's delay.
type offered struct {
	io.Reader
	patience *time.Timer
	answer   time.Duration
}

func (r offered) Read(into []byte) (int, error) {
	r.patience.Stop()
	n, err := r.Reader.Read(into)
	if err == io.EOF {
		r.patience.Reset(r.answer)
	} else {
		r.patience.Reset(UPLOAD_STALL)
	}
	return n, err
}

// answerWithin is how long a receiver has to answer for a file of so many bytes it took
// whole: it may have yet to store it.
func answerWithin(size int64) time.Duration {
	return min(30*time.Second+time.Duration(size/1_000_000)*10*time.Second, 5*time.Minute)
}

// Upload hands a medium to the receiver's /media and answers the uri it is named by
// from then on, in a file part or a profile. The part carries the medium's own type,
// so the receiver names the bytes as what they are.
func (o *OpenBSP) Upload(ctx context.Context, medium Medium) (string, error) {
	address, _, _ := strings.Cut(medium.Session, "@")
	var body bytes.Buffer
	form := multipart.NewWriter(&body)
	filename, mimeType := medium.Name, medium.MimeType
	if filename == "" {
		filename = "file"
	}
	if mimeType == "" {
		mimeType = "application/octet-stream"
	}
	header := make(textproto.MIMEHeader)
	header.Set("Content-Disposition", fmt.Sprintf(`form-data; name="file"; filename="%s"`, quoteEscaper.Replace(filename)))
	header.Set("Content-Type", mimeType)
	_, err := form.CreatePart(header)
	before := body.Len() // the file goes here, as it is read
	for _, field := range [][2]string{
		{"name", medium.Name}, {"organization_address", address}, {"session", medium.Session}, {"folder", medium.Folder},
	} {
		if err == nil && field[1] != "" {
			err = form.WriteField(field[0], field[1])
		}
	}
	if err == nil {
		err = form.Close()
	}
	if err != nil {
		return "", err
	}

	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	patience := time.AfterFunc(UPLOAD_STALL, func() { cancel(errStalled) })
	defer patience.Stop()
	whole := io.MultiReader(bytes.NewReader(body.Bytes()[:before]), medium.Body, bytes.NewReader(body.Bytes()[before:]))
	resp, err := o.post(ctx, o.mediaHTTP, mediaPath, form.FormDataContentType(),
		offered{whole, patience, answerWithin(medium.Size)}, int64(body.Len())+medium.Size)
	if err != nil {
		return "", whyEnded(ctx, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		reason, _ := io.ReadAll(io.LimitReader(resp.Body, 256))
		refused := answered(mediaPath, resp)
		refused.Reason = strings.TrimSpace(string(reason))
		return "", refused
	}
	var result struct {
		URI string `json:"uri"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return "", fmt.Errorf("media upload answered no uri: %w", err)
	}
	if result.URI == "" {
		return "", errors.New("media upload answered no uri")
	}
	return result.URI, nil
}
