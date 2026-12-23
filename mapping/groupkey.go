package mapping

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// GroupMessage is a message of a basic group by what every account in it sees
// alike. Telegram numbers a basic group's messages apart for each account, so an
// external id says which message it is to one account only (CONTRACT.md, Telegram's
// numbers); who wrote it, when and what it says are the same to all.
type GroupMessage struct {
	// The group's address and the sender's user id, "" when Telegram names none. An
	// item names the account's own messages by its number: the sender here is its
	// user id all the same (its session's own_chat), as every other account sees it.
	Chat, Sender string
	// When it was sent, by Telegram's second.
	At time.Time
	// What it does beside saying something.
	Action GroupAction
	// Its text, or its file's caption.
	Text string
	// The files it carries.
	Files []File
	// It was forwarded from a person: their user id, "" when they hide it. False for
	// one forwarded from a chat.
	FromPerson bool
	From       string
	// The user ids of whom it adds or takes out, in Telegram's order.
	Members []string
}

// File is a file as a message names it: the name its sender gave it, "" for a photo
// or one with none, and its type, `image/jpeg` for a photo.
type File struct {
	Name, MimeType string
}

// GroupAction is what a basic group's message does beside saying something. A
// forward that answers a message is a Reply.
type GroupAction string

const (
	Say     GroupAction = ""
	Reply   GroupAction = "reply"
	Forward GroupAction = "forward"
	Add     GroupAction = "add"
	Remove  GroupAction = "remove"
)

// GroupKey names the message the same for every account in the group:
//
//	<chat>/<sender>@<unix second>[~<action>].<8 hex digits>
//
// The digits are the start of the SHA-256 of what it says: its text; then, for each
// file, `\0file:`, its name, `\0` and its type; then `\0from:` and whom it was
// forwarded from, when that is a person; then `\0member:` and the user id of each
// member it adds or takes out.
//
// Two messages one person sends within a second that say the same share a key: the
// consumer that keeps them tells them apart. An edited message has the key of what
// it says now.
//
// The keys a consumer stored are matched against the ones made here: the formula
// never changes.
func (m GroupMessage) GroupKey() string {
	var said strings.Builder
	said.WriteString(m.Text)
	for _, file := range m.Files {
		fmt.Fprintf(&said, "\x00file:%s\x00%s", file.Name, file.MimeType)
	}
	if m.FromPerson {
		said.WriteString("\x00from:" + m.From)
	}
	for _, member := range m.Members {
		said.WriteString("\x00member:" + member)
	}
	sum := sha256.Sum256([]byte(said.String()))

	key := m.Chat + "/" + m.Sender + "@" + strconv.FormatInt(m.At.Unix(), 10)
	if m.Action != Say {
		key += "~" + string(m.Action)
	}
	return key + "." + hex.EncodeToString(sum[:4])
}
