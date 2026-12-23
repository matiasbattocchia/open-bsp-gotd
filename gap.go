package main

import (
	"encoding/json"
	"time"
)

// A gap is the word that says items were lost (API.md, Gaps): for good, past the
// window (cause "window"), refused by a push session's receiver ("refused"), never
// written at intake ("intake"), or cut out of Telegram's own catch-up and not read back
// ("too_long"). It is written where the
// loss is found, in the session's own order, so a consumer hears it among its
// items and re-reads the chats it names through history.
const (
	gapWindow  = "window"
	gapRefused = "refused"
	gapIntake  = "intake"
	gapTooLong = "too_long"
)

// GAP_CHATS is the most chats a gap names; past it the gap says chats_truncated.
const GAP_CHATS = 100

// loss is what a gap says of the items it stands for: when they were queued, how
// many there were, and the chats they were in. A gap that is itself lost (read by
// nobody past the window) is folded into the one that reports it, so a consumer
// that comes back late still hears every loss, as one.
type loss struct {
	from, to time.Time
	count    int
	// Of count, the items lost now, not in a gap folded in.
	fresh int
	chats []string
	seen  map[string]bool
	// A folded gap named no chats: the loss may be in any chat.
	anyChat   bool
	truncated bool
}

// add counts one lost item, a batch or a word of kind, queued at.
func (l *loss) add(kind string, payload []byte, queuedAt time.Time) {
	if kind == itemEvent {
		var word SessionEvent
		if json.Unmarshal(payload, &word) == nil && word.Event == "gap" {
			l.fold(word.Extra)
			return
		}
	}
	l.span(queuedAt, queuedAt)
	l.count++
	l.fresh++
	if kind == itemBatch {
		for _, chat := range batchChats(payload) {
			l.chat(chat)
		}
	}
}

// fold takes in a lost gap's own word of what it stood for.
func (l *loss) fold(extra map[string]any) {
	from, _ := time.Parse(time.RFC3339, stringOf(extra["from"]))
	to, _ := time.Parse(time.RFC3339, stringOf(extra["to"]))
	l.span(from, to)
	if count, ok := extra["count"].(float64); ok {
		l.count += int(count)
	}
	chats, named := extra["chats"].([]any)
	if !named {
		l.anyChat = true
	}
	for _, chat := range chats {
		l.chat(stringOf(chat))
	}
	if truncated, _ := extra["chats_truncated"].(bool); truncated {
		l.truncated = true
	}
}

func (l *loss) span(from, to time.Time) {
	if !from.IsZero() && (l.from.IsZero() || from.Before(l.from)) {
		l.from = from
	}
	if !to.IsZero() && to.After(l.to) {
		l.to = to
	}
}

func (l *loss) chat(chat string) {
	if chat == "" || l.seen[chat] {
		return
	}
	if l.seen == nil {
		l.seen = make(map[string]bool)
	}
	l.seen[chat] = true
	if len(l.chats) == GAP_CHATS {
		l.truncated = true
		return
	}
	l.chats = append(l.chats, chat)
}

// reported says whether the loss is to be said again: anything lost now, or
// earlier gaps of a session that is still somebody's to read. The gaps of a
// session the bridge no longer holds are let go once nothing else is left, so the
// stream of a consumer that never comes back ends.
func (l *loss) reported(held bool) bool {
	return l.fresh > 0 || (held && (l.count > 0 || l.anyChat || len(l.chats) > 0))
}

// extra is the gap's word. chats is absent when the loss may be in any chat, and
// empty when it was in none (only lifecycle words, or names of people); count is
// absent when the bridge cannot tell it.
func (l *loss) extra(cause string) map[string]any {
	extra := map[string]any{
		"cause": cause,
		"from":  l.from.UTC().Format(time.RFC3339),
		"to":    l.to.UTC().Format(time.RFC3339),
	}
	if l.count > 0 {
		extra["count"] = l.count
	}
	if !l.anyChat {
		extra["chats"] = append([]string{}, l.chats...)
		if l.truncated {
			extra["chats_truncated"] = true
		}
	}
	return extra
}

// batchChats are the chats a batch's traffic was in, oldest first: each line's
// conversation_address, and a room line's address. The contacts feed names
// people, not chats, and is left out.
func batchChats(payload []byte) []string {
	type line struct {
		Chat string `json:"conversation_address"`
	}
	var batch struct {
		Messages []line `json:"messages"`
		Statuses []line `json:"statuses"`
		Edits    []line `json:"edits"`
		Revokes  []line `json:"revokes"`
		Typing   []line `json:"typing"`
		Rooms    []struct {
			Address string `json:"address"`
		} `json:"rooms"`
	}
	if json.Unmarshal(payload, &batch) != nil {
		return nil
	}
	var chats []string
	for _, lines := range [][]line{batch.Messages, batch.Statuses, batch.Edits, batch.Revokes, batch.Typing} {
		for _, l := range lines {
			chats = append(chats, l.Chat)
		}
	}
	for _, room := range batch.Rooms {
		chats = append(chats, room.Address)
	}
	return chats
}

func stringOf(v any) string {
	s, _ := v.(string)
	return s
}

// keyWord is a word about the session a key names, which the bridge may no
// longer hold.
func keyWord(raw, agentID, event string, extra map[string]any) SessionEvent {
	key, _ := parseSessionKey(raw)
	return SessionEvent{
		Event:          event,
		Session:        raw,
		Owner:          key.owner,
		OrganizationID: key.owner,
		Address:        key.address,
		AgentID:        agentID,
		Extra:          extra,
	}
}
