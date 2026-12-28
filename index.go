package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/matiasbattocchia/open-bsp-gotd/mapping"
)

// The bridge remembers each message it admitted for INDEX_KEPT, by its id and with
// nothing of what it said but a hash: Telegram names what happens to a message later by its id
// alone, and what an edit moved it does not say at all. So the index says which chat
// a delete is in when Telegram does not, whether a message is a voice note that was
// just listened to, whether an edit changed its medium, and what a reply to a bot's
// buttons presses. Of a chat where Telegram hands out codes it has the numbers alone, so that
// a delete there is told from one nobody can place, and is not said (codes.go).

// INDEX_KEPT is how long a message is remembered.
const INDEX_KEPT = 30 * 24 * time.Hour

// messageKey names a message in a session.
type messageKey struct {
	chat string
	id   int
}

// indexed is what is remembered of a message.
type indexed struct {
	at time.Time
	// What it carries, "" for text: `photo:<id>`, `document:<id>`, `poll:<id>`, or a
	// checklist's or an invoice's own state (messages.go).
	medium string
	// It is a voice note or a round video, which its hearing answers with played.
	played bool
	// The account wrote it: whoever hears it is the other side.
	own bool
	// What it offers, nil when it offers nothing.
	choices *InteractiveData
	// A hash of its words (wordsOf), which says that they changed and nothing of them.
	words string
	// The message itself was delivered, not only what happened to it since: an edit is
	// told of a message the bridge missed as of any other.
	said bool
}

// externalID is a message's id on the wire (CONTRACT.md, Telegram's numbers).
func externalID(address, chat string, id int) string {
	return "tgd." + address + "." + chat + "." + strconv.Itoa(id)
}

func (s *Session) messageID(chat string, id int) string {
	return externalID(s.Address, chat, id)
}

// parseMessageID reads a message's external id back. An action's, which has more
// after the message's (`…/edit/…`), names the message it was done to.
func (s *Session) parseMessageID(raw string) (messageKey, error) {
	parts := strings.Split(raw, ".")
	if len(parts) != 4 || parts[0] != "tgd" || parts[1] != s.Address {
		return messageKey{}, fmt.Errorf("%q names no message of this session", raw)
	}
	digits, _, _ := strings.Cut(parts[3], "/")
	id, err := strconv.Atoi(digits)
	if err != nil || id <= 0 {
		return messageKey{}, fmt.Errorf("%q names no message of this session", raw)
	}
	if _, _, err := mapping.ParseChatAddress(parts[2]); err != nil {
		return messageKey{}, fmt.Errorf("%q names no message of this session", raw)
	}
	return messageKey{chat: parts[2], id: id}, nil
}

// indexed is what is remembered of a message as of this run, nil when it is not.
func (r *run) indexed(ctx context.Context, at messageKey) (*indexed, error) {
	for up := r; up != nil; up = up.parent {
		if message, ok := up.index[at]; ok {
			return message, nil
		}
	}
	return r.m.store.indexed(ctx, r.session.key().String(), at)
}

// wordsOf is a hash of a message's words and their styles, and of the document it is.
func wordsOf(content MessageContent) string {
	return hashOf(encoded([]any{content.Text, content.Entities, content.withoutURIs().Rich}))
}

func (r *run) note(at messageKey, message indexed) {
	if r.index == nil {
		r.index = make(map[messageKey]*indexed)
	}
	r.index[at] = &message
}

func (s *Store) indexed(ctx context.Context, session string, at messageKey) (*indexed, error) {
	return scanIndexed(s.DB.QueryRowContext(ctx, `
		select at, medium, played, own, choices, words, said from bridge_messages where session = $1 and chat = $2 and id = $3`,
		session, at.chat, at.id))
}

func scanIndexed(row *sql.Row) (*indexed, error) {
	var (
		message indexed
		at      int64
		choices string
	)
	err := row.Scan(&at, &message.medium, &message.played, &message.own, &choices, &message.words, &message.said)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read a message's index: %w", err)
	}
	message.at = fromMillis(at)
	if choices != "" {
		if err := json.Unmarshal([]byte(choices), &message.choices); err != nil {
			return nil, fmt.Errorf("read a message's choices: %w", err)
		}
	}
	return &message, nil
}

// chatOf is the chat of a message Telegram names by its id alone: one numbered
// with the account's own, in a direct chat or a basic group. "" when the bridge
// remembers no such one, nor holds it.
func (r *run) chatOf(ctx context.Context, id int) (string, error) {
	if chat := r.heldOf(id); chat != "" {
		return chat, nil
	}
	for up := r; up != nil; up = up.parent {
		for at := range up.index {
			if at.id == id && !strings.HasPrefix(at.chat, "-100") {
				return at.chat, nil
			}
		}
	}
	return r.m.store.chatOf(ctx, r.session.key().String(), id)
}

func (s *Store) chatOf(ctx context.Context, session string, id int) (string, error) {
	var chat string
	err := s.DB.QueryRowContext(ctx, `
		select chat from bridge_messages where session = $1 and id = $2 and shared order by at desc limit 1`,
		session, id).Scan(&chat)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("find the chat of message %d: %w", id, err)
	}
	return chat, nil
}

// saidBetween are the messages of a chat that were delivered, by their numbers, of those
// numbered from through to.
func (s *Store) saidBetween(ctx context.Context, session, chat string, from, to int) (map[int]bool, error) {
	rows, err := s.DB.QueryContext(ctx, `
		select id from bridge_messages where session = $1 and chat = $2 and id between $3 and $4 and said`,
		session, chat, from, to)
	if err != nil {
		return nil, fmt.Errorf("read what was said in %s: %w", chat, err)
	}
	defer rows.Close()
	said := make(map[int]bool)
	for rows.Next() {
		var id int
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		said[id] = true
	}
	return said, rows.Err()
}

// holding is the message that carries a medium, a poll's say, by what the index
// remembers it as.
func (r *run) holding(ctx context.Context, medium string) (at messageKey, found bool, err error) {
	for up := r; up != nil; up = up.parent {
		for at, message := range up.index {
			if message.medium == medium {
				return at, true, nil
			}
		}
	}
	err = r.m.store.DB.QueryRowContext(ctx, `
		select chat, id from bridge_messages where session = $1 and medium = $2 order by at desc limit 1`,
		r.session.key().String(), medium).Scan(&at.chat, &at.id)
	if errors.Is(err, sql.ErrNoRows) {
		return at, false, nil
	}
	if err != nil {
		return at, false, fmt.Errorf("find the message with %s: %w", medium, err)
	}
	return at, true, nil
}

// writeIndexed keeps what is remembered of a message, over what was, or under it: then
// what was known stays, and only that the message was delivered is added.
func writeIndexed(ctx context.Context, db execer, session string, at messageKey, message *indexed, over bool) error {
	choices := ""
	if message.choices != nil {
		raw, err := json.Marshal(message.choices)
		if err != nil {
			return err
		}
		choices = string(raw)
	}
	news := ""
	if over {
		news = `medium = excluded.medium, played = excluded.played, choices = excluded.choices, words = excluded.words, `
	}
	_, err := db.ExecContext(ctx, `
		insert into bridge_messages (session, chat, id, shared, at, medium, played, choices, said, words, own)
		values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
		on conflict (session, chat, id) do update set `+news+`said = bridge_messages.said or excluded.said`,
		session, at.chat, at.id, !strings.HasPrefix(at.chat, "-100"), millis(message.at), message.medium, message.played, choices, message.said, message.words, message.own)
	return err
}

// INDEX_SWEEP is how often messages past INDEX_KEPT are forgotten.
const INDEX_SWEEP = 6 * time.Hour

// sweepIndex forgets the messages past INDEX_KEPT, their reactions and their votes, at
// once and every INDEX_SWEEP, until ctx ends.
func (m *Manager) sweepIndex(ctx context.Context) {
	for {
		before := millis(m.now().Add(-INDEX_KEPT))
		for _, statement := range []string{
			`delete from bridge_messages where at < $1`,
			`delete from bridge_reactions where at < $1`,
			`delete from bridge_poll_votes where at < $1`,
		} {
			if _, err := m.store.DB.ExecContext(ctx, statement, before); err != nil && ctx.Err() == nil {
				m.log.Error("forgetting old messages", "error", err)
			}
		}
		if sleep(ctx, INDEX_SWEEP) != nil {
			return
		}
	}
}
