package main

import (
	"context"
	"database/sql"
	"fmt"
	"sync"
	"time"
)

// Seen chats (API.md). The bridge keeps a record of each chat a session has
// seen, admitted or refused, for the session's life: its kind, its name and
// member count as far as the bridge knows them without a read, when it last saw
// traffic in it, and the newest message it saw there, by its id alone, which a
// channel's read-back starts from (catchup.go). Nothing of what was said is kept.
//
// A chat the rule refuses is announced on the batch's chat_seen feed, so its
// consumer can offer it to be watched: the first time it is refused, when its
// name changes, and then once a day while it has traffic. A chat on ignore is
// announced on first sight and on a rename alone, and its record keeps no trace
// of its activity: no last activity and no newest message while it is ignored,
// and those recorded before are cleared when a rule puts it on ignore.
//
// The records are held in memory, loaded at a session's first sighting, and
// written behind every CHATS_WRITE_BEHIND; an announcement is written at once,
// so a restart does not announce again. They are forgotten with the session.

// CHATS_WRITE_BEHIND is how often the records a session changed are written.
const CHATS_WRITE_BEHIND = time.Minute

// CHAT_SEEN_DAILY is how long a refused chat goes unannounced while it has
// traffic.
const CHAT_SEEN_DAILY = 24 * time.Hour

// The reasons a chat_seen entry is sent.
const (
	seenFirst   = "first"
	seenRenamed = "renamed"
	seenDaily   = "daily"
)

// ChatSeen is a refused chat's announcement on the chat_seen feed: content-free,
// never a message, a sender or a count of messages.
type ChatSeen struct {
	Address      string `json:"address"`
	Kind         string `json:"kind"`
	Name         string `json:"name,omitempty"`
	Members      int    `json:"members,omitempty"`
	LastActivity string `json:"last_activity,omitempty"`
	Ignored      bool   `json:"ignored"`
	Reason       string `json:"reason"`
}

// seenChat is the record of one chat.
type seenChat struct {
	kind         chatKind
	name         string
	members      int
	lastActivity time.Time
	// The newest message seen in the chat, by Telegram's id.
	newest        int
	announcedAt   time.Time
	announcedName string
	// The address the group had before Telegram moved it to this one, "" when it
	// never moved: until a rule names this one, it is judged by that.
	movedFrom string
	dirty     bool
}

// chatRecords are a session's records, by the chat's address.
type chatRecords struct {
	mu     sync.Mutex
	loaded bool
	gone   bool // the session ended: nothing is written any more
	chats  map[string]*seenChat
}

// sighting is what intake knows of an item's chat as it judges it: the chat, the
// kind of line, and what the record takes from it without a read.
type sighting struct {
	chat string
	kind chatKind
	line itemLine
	// When the traffic happened; zero is no traffic of the chat's (the account's
	// own view of it), which moves no last activity.
	at time.Time
	// The chat's name and member count where the update says them.
	name    string
	members int
	// The message that moves the chat's newest, if the item is one.
	message int
	// What the update says the account is in a channel.
	role channelRole
}

// channelRole is what an update says the account is in a channel, by naming it.
type channelRole uint8

const (
	roleUnsaid channelRole = iota
	roleFollows
	roleRuns
)

// knownChat is what the session's record holds of a chat, the zero record when it
// holds none.
func (m *Manager) knownChat(ctx context.Context, session *Session, chat string) (seenChat, error) {
	records := &session.chats
	records.mu.Lock()
	defer records.mu.Unlock()
	if records.gone {
		return seenChat{}, nil
	}
	if err := m.loadChats(ctx, session); err != nil {
		return seenChat{}, err
	}
	if rec := records.chats[chat]; rec != nil {
		return *rec, nil
	}
	return seenChat{}, nil
}

// sawChat keeps what an item says of its chat in the session's record, and
// announces a refused chat when it is due. An error is the record or the
// announcement not written: the item is not handled, and comes again.
func (m *Manager) sawChat(ctx context.Context, session *Session, s sighting, verdict filterVerdict) error {
	if s.chat == "" {
		return nil
	}
	records := &session.chats
	records.mu.Lock()
	defer records.mu.Unlock()
	if records.gone {
		return nil
	}
	if err := m.loadChats(ctx, session); err != nil {
		return err
	}
	rec := records.chats[s.chat]
	if rec == nil {
		rec = &seenChat{}
		records.chats[s.chat] = rec
	}
	rec.kind = s.kind
	if s.name != "" {
		rec.name = s.name
	}
	if s.members > 0 {
		rec.members = s.members
	}
	ignored := verdict == refuseIgnored
	if ignored {
		// a chat its consumer turned away keeps no trace of its activity
		rec.lastActivity, rec.newest = time.Time{}, 0
	} else {
		if s.at.After(rec.lastActivity) {
			rec.lastActivity = s.at
		}
		if !verdict.admits() { // an admitted one's moves once it is written (newestIn)
			rec.newest = max(rec.newest, s.message)
		}
	}
	rec.dirty = true
	if verdict.admits() {
		return nil
	}

	now := m.now()
	reason := ""
	switch {
	case rec.announcedAt.IsZero():
		reason = seenFirst
	case rec.name != "" && rec.name != rec.announcedName:
		reason = seenRenamed
	case !ignored && !s.at.IsZero() && now.Sub(rec.announcedAt) >= CHAT_SEEN_DAILY && rec.lastActivity.After(rec.announcedAt):
		reason = seenDaily
	}
	if reason == "" {
		return nil
	}
	seen := ChatSeen{Address: s.chat, Kind: s.kind.String(), Name: rec.name, Members: rec.members, Ignored: ignored, Reason: reason}
	if s.kind == chatDirect {
		seen.Members = 0
	}
	if !rec.lastActivity.IsZero() {
		seen.LastActivity = stamp(rec.lastActivity)
	}
	entry, err := batchEntry(session.key(), WebhookBatch{ChatSeen: []ChatSeen{seen}})
	if err != nil {
		return err
	}
	// written with its record, so a restart does not announce it again
	announced := *rec
	announced.announcedAt, announced.announcedName, announced.dirty = now, rec.name, false
	if err := m.outbox.Append(ctx, session, []streamEntry{entry}, func(ctx context.Context, tx *sql.Tx) error {
		return writeChat(ctx, tx, session.key().String(), s.chat, &announced)
	}); err != nil {
		return fmt.Errorf("announce %s: %w", s.chat, err)
	}
	*rec = announced
	return nil
}

// newestIn moves the newest message of a chat, once that message is written.
func (m *Manager) newestIn(session *Session, chat string, id int) {
	records := &session.chats
	records.mu.Lock()
	defer records.mu.Unlock()
	if rec := records.chats[chat]; rec != nil && id > rec.newest {
		rec.newest, rec.dirty = id, true
	}
}

// movedChat notes that Telegram moved the group at from to a new id, to: until a
// rule names the new one, it is judged by the old. What is known of the group
// goes with it, but its newest message, which the new id numbers afresh.
func (m *Manager) movedChat(ctx context.Context, session *Session, from, to string) error {
	records := &session.chats
	records.mu.Lock()
	defer records.mu.Unlock()
	if records.gone {
		return nil
	}
	if err := m.loadChats(ctx, session); err != nil {
		return err
	}
	rec := records.chats[to]
	if rec == nil {
		rec = &seenChat{kind: chatGroup}
		records.chats[to] = rec
	}
	if rec.movedFrom == from {
		return nil
	}
	if old := records.chats[from]; old != nil {
		if rec.name == "" {
			rec.name = old.name
		}
		if rec.members == 0 {
			rec.members = old.members
		}
		if rec.announcedAt.IsZero() {
			rec.announcedAt, rec.announcedName = old.announcedAt, old.announcedName
		}
	}
	rec.movedFrom = from
	if err := writeChat(ctx, m.store.DB, session.key().String(), to, rec); err != nil {
		rec.movedFrom = ""
		return fmt.Errorf("keep the move of %s to %s: %w", from, to, err)
	}
	rec.dirty = false
	return nil
}

// stamp is a time as the wire spells it: RFC 3339, in UTC.
func stamp(t time.Time) string {
	return t.UTC().Format(time.RFC3339)
}

func millis(t time.Time) int64 {
	if t.IsZero() {
		return 0
	}
	return t.UnixMilli()
}

func fromMillis(ms int64) time.Time {
	if ms == 0 {
		return time.Time{}
	}
	return time.UnixMilli(ms)
}

// loadChats reads the session's records once, its lock held.
func (m *Manager) loadChats(ctx context.Context, session *Session) error {
	records := &session.chats
	if records.loaded {
		return nil
	}
	rows, err := m.store.DB.QueryContext(ctx, `
		select chat, kind, name, members, last_activity, newest, announced_at, announced_name, moved_from
		from bridge_chats where session = $1`, session.key().String())
	if err != nil {
		return fmt.Errorf("read the chats of %s: %w", session.key(), err)
	}
	defer rows.Close()
	chats := map[string]*seenChat{}
	for rows.Next() {
		var (
			address, kind   string
			rec             seenChat
			last, announced int64
		)
		if err := rows.Scan(&address, &kind, &rec.name, &rec.members, &last, &rec.newest, &announced,
			&rec.announcedName, &rec.movedFrom); err != nil {
			return err
		}
		rec.kind = chatKindOf(kind)
		rec.lastActivity, rec.announcedAt = fromMillis(last), fromMillis(announced)
		chats[address] = &rec
	}
	if err := rows.Err(); err != nil {
		return err
	}
	records.chats, records.loaded = chats, true
	return nil
}

// writeChat keeps one record as it stands.
func writeChat(ctx context.Context, db execer, key, address string, rec *seenChat) error {
	_, err := db.ExecContext(ctx, `
		insert into bridge_chats (session, chat, kind, name, members, last_activity, newest, announced_at, announced_name, moved_from)
		values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
		on conflict (session, chat) do update set
			kind = excluded.kind, name = excluded.name, members = excluded.members,
			last_activity = excluded.last_activity, newest = excluded.newest, announced_at = excluded.announced_at,
			announced_name = excluded.announced_name, moved_from = excluded.moved_from`,
		key, address, rec.kind.String(), rec.name, rec.members, millis(rec.lastActivity), rec.newest,
		millis(rec.announcedAt), rec.announcedName, rec.movedFrom)
	return err
}

// writeChats writes the records the session changed since they were last
// written, in one transaction; what does not write stays to be written.
func (m *Manager) writeChats(ctx context.Context, session *Session) error {
	records := &session.chats
	records.mu.Lock()
	defer records.mu.Unlock()
	if records.gone || !records.loaded {
		return nil
	}
	tx, err := m.store.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	key := session.key().String()
	var written []*seenChat
	for address, rec := range records.chats {
		if !rec.dirty {
			continue
		}
		if err := writeChat(ctx, tx, key, address, rec); err != nil {
			return err
		}
		written = append(written, rec)
	}
	if len(written) == 0 {
		return nil
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	for _, rec := range written {
		rec.dirty = false
	}
	return nil
}

// writeChatsBehind writes every held session's changed records each
// CHATS_WRITE_BEHIND, until ctx ends.
func (m *Manager) writeChatsBehind(ctx context.Context) {
	ticker := time.NewTicker(CHATS_WRITE_BEHIND)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		for _, session := range m.Sessions("") {
			if err := m.writeChats(ctx, session); err != nil {
				m.log.Warn("writing a session's chats: again shortly", "session", session.key().String(), "error", err)
			}
		}
	}
}

// forgetChats drops a session's records, which end with it.
func (m *Manager) forgetChats(ctx context.Context, session *Session) error {
	records := &session.chats
	records.mu.Lock()
	defer records.mu.Unlock()
	records.gone, records.chats = true, nil
	_, err := m.store.DB.ExecContext(ctx, `delete from bridge_chats where session = $1`, session.key().String())
	return err
}

// forgetIgnored clears what the records hold of the activity of each chat the
// rule puts on ignore, its last activity and its newest message, at once: nothing
// recorded before the chat was turned away survives it.
func (m *Manager) forgetIgnored(ctx context.Context, session *Session, rule *filterRule) error {
	if rule == nil || len(rule.ignore) == 0 {
		return nil
	}
	if err := m.forgetIgnoredListed(ctx, session, rule); err != nil {
		return err
	}
	records := &session.chats
	records.mu.Lock()
	defer records.mu.Unlock()
	if records.gone {
		return nil
	}
	if err := m.loadChats(ctx, session); err != nil {
		return err
	}
	for address, rec := range records.chats {
		if rec.lastActivity.IsZero() && rec.newest == 0 {
			continue
		}
		if rule.admit(filterItem{chat: address, was: rec.movedFrom, number: session.numberOf(address), kind: rec.kind}) != refuseIgnored {
			continue
		}
		rec.lastActivity, rec.newest = time.Time{}, 0
		if _, err := m.store.DB.ExecContext(ctx, `
			update bridge_chats set last_activity = 0, newest = 0 where session = $1 and chat = $2`,
			session.key().String(), address); err != nil {
			rec.dirty = true
			return fmt.Errorf("clear the activity of %s: %w", address, err)
		}
	}
	return nil
}

// forgetIgnoredListed is forgetIgnored for what the chat list said (chatlist.go).
func (m *Manager) forgetIgnoredListed(ctx context.Context, session *Session, rule *filterRule) error {
	states, err := m.store.chatStates(ctx, session.key().String())
	if err != nil {
		return err
	}
	return m.inTurn(ctx, session, func(r *run) error {
		for chat, state := range states {
			if state.LastAt == 0 {
				continue
			}
			known, err := m.knownChat(ctx, session, chat)
			if err != nil {
				return err
			}
			kind, _, _, err := r.chatFacts(ctx, chat)
			if err != nil {
				return err
			}
			if rule.admit(filterItem{chat: chat, was: known.movedFrom, number: session.numberOf(chat), kind: kind}) != refuseIgnored {
				continue
			}
			now, err := r.chatState(ctx, chat)
			if err != nil {
				return err
			}
			now.LastAt = 0
			r.change(chat, now)
		}
		return nil
	})
}
