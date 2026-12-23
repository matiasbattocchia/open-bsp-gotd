package main

import (
	"encoding/hex"
	"strings"
	"unicode"
	"unicode/utf8"
)

// A bot's message that offers choices, in WhatsApp's shape (CONTRACT.md,
// Buttons).

// hexID marks the id of a button whose data is no text.
const hexID = "hex:"

// callbackID is the id an inline button's data reads as.
func callbackID(data []byte) string {
	text := string(data)
	if utf8.ValidString(text) && !strings.HasPrefix(text, hexID) && strings.IndexFunc(text, unicode.IsControl) < 0 {
		return text
	}
	return hexID + hex.EncodeToString(data)
}

// callbackData is the data an option's id stands for.
func callbackData(id string) []byte {
	if digits, ok := strings.CutPrefix(id, hexID); ok {
		if data, err := hex.DecodeString(digits); err == nil {
			return data
		}
	}
	return []byte(id)
}

// InteractiveData is what a message offers (DataPart kind "interactive", or
// content.interactive on a part that is not a text). Form is Telegram's own
// shape, "inline_keyboard" or "reply_keyboard"; Options are what a reply can
// press, Links what leaves the chat or needs Telegram's own app.
type InteractiveData struct {
	Form    string              `json:"form"`
	Options []InteractiveOption `json:"options,omitempty"`
	Links   []InteractiveLink   `json:"links,omitempty"`
}

// InteractiveOption is one pressable choice, Row its row on the keyboard, from
// the top. ID is what its press carries: an inline button's data, as text or as
// `hex:<digits>` when it is none, or a reply keyboard's own text.
type InteractiveOption struct {
	ID    string `json:"id"`
	Title string `json:"title"`
	Row   int    `json:"row"`
}

// InteractiveLink is a button that leaves the chat, by its URL, or one that
// needs Telegram's own app, which Action names. Neither can be pressed.
type InteractiveLink struct {
	Title  string `json:"title"`
	URL    string `json:"url,omitempty"`
	Action string `json:"action,omitempty"`
	Row    int    `json:"row"`
}
