package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/matiasbattocchia/open-bsp-gotd/mapping"
)

// A session's filter decides what the bridge takes in (API.md, The filter). Its
// consumer writes the rule, the bridge keeps it beside the session, and each item
// is judged by its chat. This file holds the rule, where it is kept, the routes
// that write and read it, and the judge. The judge is pure: it sees what intake
// already holds of an item's chat (filterItem), reads nothing, and answers a
// verdict. Intake judges each update first, before it reads or keeps anything of
// it, and a dispatch into a chat the rule refuses is not sent.

// A rule's two modes.
const (
	modeNone = "none" // only what is watched passes
	modeAll  = "all"  // everything not refused passes
)

// REVISION_MAX is the longest revision a writer may name, in bytes.
const REVISION_MAX = 128

// refSelf is how a rule names the account's own chat without its address, which a
// pairing learns only as it completes.
const refSelf = "self"

// filterRule is a session's rule as its consumer wrote it, and the index the judge
// reads it by: watch and ignore, each chat by its address.
type filterRule struct {
	Revision  string          `json:"revision"`
	Mode      string          `json:"mode"`
	Watch     []string        `json:"watch"`
	Ignore    []string        `json:"ignore"`
	WatchOnly filterWatchOnly `json:"watch_only"`

	watch, ignore map[string]bool
}

// filterWatchOnly is what passes under mode all only when watched: a channel, with
// Broadcast; a group of at least MinMembers members, with MinMembers above 0.
type filterWatchOnly struct {
	Broadcast  bool `json:"broadcast"`
	MinMembers int  `json:"min_members"`
}

var errInvalidRule = errors.New("invalid rule")

// compile checks that the rule is one the judge can read, and indexes its lists. A
// mode the judge does not know would admit or refuse by accident, so it is refused
// at the door, as is a revision the echo could not carry back, and a chat named by
// anything but its address: the judge asks nobody whose an @handle or a number is,
// so one would sit there and match nothing.
func (r *filterRule) compile() error {
	switch {
	case r.Revision == "":
		return fmt.Errorf("%w: revision is required", errInvalidRule)
	case len(r.Revision) > REVISION_MAX:
		return fmt.Errorf("%w: revision is %d bytes, at most %d", errInvalidRule, len(r.Revision), REVISION_MAX)
	case r.Mode != modeNone && r.Mode != modeAll:
		return fmt.Errorf(`%w: mode must be "none" or "all", not %q`, errInvalidRule, r.Mode)
	case r.WatchOnly.MinMembers < 0:
		return fmt.Errorf("%w: watch_only.min_members must be 0 or more", errInvalidRule)
	}
	index := func(list string, refs []string) (map[string]bool, error) {
		keys := make(map[string]bool, len(refs))
		for _, ref := range refs {
			chat := strings.TrimSpace(ref)
			if _, _, err := mapping.ParseChatAddress(chat); err != nil && chat != refSelf {
				return nil, fmt.Errorf(`%w: %q in %s names no chat: a rule takes its address, as items and GET /chats write it, or "self" for the account's own chat, and no @handle or phone number`, errInvalidRule, ref, list)
			}
			keys[chat] = true
		}
		return keys, nil
	}
	var err error
	if r.watch, err = index("watch", r.Watch); err != nil {
		return err
	}
	if r.ignore, err = index("ignore", r.Ignore); err != nil {
		return err
	}
	if r.Watch == nil {
		r.Watch = []string{}
	}
	if r.Ignore == nil {
		r.Ignore = []string{}
	}
	return nil
}

// means has the index hold the account's address where the rule wrote `self`. It writes
// the first time alone, before the judge has the rule (filterCache.hold).
func (r *filterRule) means(self string) {
	for _, chats := range []map[string]bool{r.watch, r.ignore} {
		if chats[refSelf] {
			delete(chats, refSelf)
			chats[self] = true
		}
	}
}

// chatKind is what a chat is, which decides what of watch_only applies to it.
type chatKind uint8

const (
	chatDirect chatKind = iota
	chatGroup
	chatChannel
)

func (k chatKind) String() string {
	return [...]string{"direct", "group", "channel"}[k]
}

func chatKindOf(word string) chatKind {
	switch word {
	case "group":
		return chatGroup
	case "channel":
		return chatChannel
	}
	return chatDirect
}

// itemLine is the kind of item judged, which decides how much of the rule it meets.
type itemLine uint8

const (
	// A chat's traffic: a message, edit, revoke, reaction, receipt, typing, a room
	// line, a call. The whole rule judges it.
	lineTraffic itemLine = iota
	// A room's joined or left line: judged by mode and lists alone, never watch_only,
	// so a consumer that watches a group's people hears them come and go anywhere.
	lineMembership
	// A lifecycle word, a gap, a group's upgrade, a delete that names no chat: no
	// rule refuses it.
	lineAlways
)

// filterItem is what the judge sees of an item: its kind of line, and its chat as
// intake holds it before any read.
type filterItem struct {
	line itemLine
	kind chatKind
	// The chat's address, and the one it had before Telegram moved the group to a
	// new id, "" for a chat that never moved.
	chat, was string
	// A group's member count as last known; 0 when the bridge does not know it.
	members int
}

// filterVerdict is what the judge answers: whether the item passes, and which
// step of the rule said so (API.md, How a rule judges). A refusal for ignore is
// told apart, since a seen chat says whether it is ignored.
type filterVerdict uint8

const (
	admitNoRule filterVerdict = iota // no rule: everything passes
	admitAlways                      // a word, a gap, an upgrade, a chatless delete
	admitWatched
	admitMode // mode all, and watch_only did not refuse it
	refuseIgnored
	refuseMode      // mode none, and not watched
	refuseWatchOnly // mode all, a channel or a group too large, not watched
	refuseFollowed  // a channel the account follows and does not run, not watched
	refuseCodes     // a chat where Telegram hands out codes, whatever the rule
)

func (v filterVerdict) admits() bool {
	return v < refuseIgnored
}

func (v filterVerdict) String() string {
	return [...]string{"no rule", "always", "watched", "mode", "ignored", "unwatched", "watch_only", "followed", "codes"}[v]
}

// admit judges an item by the rule, in API.md's order, the first step that applies
// deciding: what always passes; ignore, even over watch; watch; mode none; mode
// all, unless watch_only refuses, which a membership line skips and a group of
// unknown size passes (judgeChat reads its size first). A nil rule admits
// everything. A group that moved to a new id is judged under the old one while no
// list names the new.
func (r *filterRule) admit(item filterItem) filterVerdict {
	if r == nil {
		return admitNoRule
	}
	chat := item.chat
	if item.was != "" && !r.ignore[chat] && !r.watch[chat] {
		chat = item.was
	}
	switch {
	case item.line == lineAlways:
		return admitAlways
	case r.ignore[chat]:
		return refuseIgnored
	case r.watch[chat]:
		return admitWatched
	case r.Mode != modeAll:
		return refuseMode
	case item.line == lineMembership:
		return admitMode
	case item.kind == chatChannel && r.WatchOnly.Broadcast:
		return refuseWatchOnly
	case item.kind == chatGroup && r.WatchOnly.MinMembers > 0 && item.members >= r.WatchOnly.MinMembers:
		return refuseWatchOnly
	}
	return admitMode
}

// errUnjudged is an item intake could not judge: the rule did not read, or something of
// its chat that the rule asks for and Telegram may tell later (unread). It is held back,
// never dropped, and no try of its update is counted for it: nothing is wrong with the
// update, and it is judged once it can be. A rule that cannot be read stops intake until
// then, and a chat that cannot be judged only its own (held.go).
var errUnjudged = errors.New("not judged")

// admit judges an item of a chat at intake, before anything that costs, and
// keeps what it says of the chat in the session's record, announcing a refused
// chat when it is due (chats.go). It answers the verdict, or errUnjudged, or the
// error of a record or an announcement not written.
func (m *Manager) admit(ctx context.Context, session *Session, s sighting) (filterVerdict, error) {
	verdict, members, err := m.judge(ctx, session, s)
	if err != nil {
		return verdict, fmt.Errorf("%w: %w", errUnjudged, err)
	}
	if verdict == refuseCodes { // nobody could watch it: it is not announced
		return verdict, nil
	}
	s.members = members // a size read is kept: it is read once
	return verdict, m.sawChat(ctx, session, s, verdict)
}

// judgeChat judges an item of a session's chat by the session's rule. With no rule
// it answers at once, reading nothing of the chat. An error means it could not
// judge, the verdict meaningless: the rule, or the chat's record, cannot be read.
func (m *Manager) judgeChat(ctx context.Context, session *Session, s sighting) (filterVerdict, error) {
	verdict, _, err := m.judge(ctx, session, s)
	return verdict, err
}

// judge is judgeChat, answering beside the verdict the size it was made with, 0 when
// nobody knows it. Over the rule stand two things. A chat where Telegram hands out codes
// never passes (codes.go), and is asked about first, so that nothing it waits for or reads
// comes of one. And what a channel is: one the account only follows is somebody else's paper
// and no conversation of its own, and passes when a rule's watch names it and not otherwise.
// It is announced as any refused chat is, to a consumer with no rule too, which learns by it
// that it could watch it (open-bsp-whatsmeow drops them all, and is silent of them: nobody
// can watch one there).
func (m *Manager) judge(ctx context.Context, session *Session, s sighting) (filterVerdict, int, error) {
	if handsOutCodes(s.chat) {
		return refuseCodes, 0, nil
	}
	verdict, members, err := m.judgeByRule(ctx, session, s)
	if err != nil || s.kind != chatChannel || (verdict != admitNoRule && verdict != admitMode) || s.role == roleRuns {
		return verdict, members, err
	}
	runs, err := m.runsChannel(ctx, session, s)
	if err != nil {
		return refuseFollowed, members, &unread{chat: s.chat, cause: err}
	}
	if !runs {
		verdict = refuseFollowed
	}
	return verdict, members, nil
}

func (m *Manager) judgeByRule(ctx context.Context, session *Session, s sighting) (filterVerdict, int, error) {
	rule, err := m.store.Filter(ctx, session.key().String())
	if err != nil {
		return refuseMode, 0, err
	}
	if rule == nil {
		return admitNoRule, s.members, nil
	}
	known, err := m.knownChat(ctx, session, s.chat)
	if err != nil {
		return refuseMode, 0, err
	}
	item := filterItem{line: s.line, kind: s.kind, chat: s.chat, was: known.movedFrom, members: s.members}
	if item.members == 0 {
		item.members = known.members
	}
	verdict := rule.admit(item)
	// a group of unknown size, passed for it, is judged by its size once a read of
	// the group has it; it passes only when Telegram refuses that read
	if verdict == admitMode && item.kind == chatGroup && item.line != lineMembership && item.members == 0 &&
		rule.WatchOnly.MinMembers > 0 && m.readGroupSize != nil {
		if item.members, err = m.readGroupSize(ctx, session, s.chat); err != nil {
			return refuseMode, 0, &unread{chat: s.chat, cause: err}
		}
		verdict = rule.admit(item)
	}
	return verdict, item.members, nil
}

// ignores answers whether the session's rule names a chat to ignore, asking Telegram
// nothing: no other step of a rule matters to it.
func (m *Manager) ignores(ctx context.Context, session *Session, chat string) (bool, error) {
	rule, err := m.store.Filter(ctx, session.key().String())
	if err != nil || rule == nil {
		return false, err
	}
	known, err := m.knownChat(ctx, session, chat)
	if err != nil {
		return false, err
	}
	return rule.admit(filterItem{chat: chat, was: known.movedFrom}) == refuseIgnored, nil
}

// filterCache holds each session's rule as the store has it, read once: the judge
// runs on every update, and a rule changes only when its consumer writes it. A key
// is present once read, nil for a session with no rule.
type filterCache struct {
	// One writer at a time, so the rule cached is the store's last write.
	write sync.Mutex

	mu    sync.RWMutex
	rules map[string]*filterRule
	// How many writes failed: a rule read while one did may be the one it replaced.
	failed int
}

// remembered is the rule cached, ok false when none was read, and how many writes had
// failed by then, for settle.
func (c *filterCache) remembered(key string) (rule *filterRule, ok bool, failed int) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	rule, ok = c.rules[key]
	return rule, ok, c.failed
}

// written caches rule once the store has it, nil for none. A write that failed may have
// landed, its answer lost: the rule cached is forgotten, and the next read asks the store
// which it has. So it is after a conflict too, which may be with this very write: the driver
// runs a statement again whose connection was cut, and the second run finds the first one's.
func (c *filterCache) written(key string, rule *filterRule, err error) {
	if err == nil {
		c.set(key, rule)
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.rules, key)
	c.failed++
}

func (c *filterCache) set(key string, rule *filterRule) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.hold(key, rule)
}

// hold makes rule what the session key names is judged by. c.mu is held.
func (c *filterCache) hold(key string, rule *filterRule) {
	if c.rules == nil {
		c.rules = make(map[string]*filterRule)
	}
	if rule != nil {
		session, _ := parseSessionKey(key)
		rule.means(session.address)
	}
	c.rules[key] = rule
}

// settle caches a rule read from the store, and answers the rule cached: the one
// read, unless a write cached another while the read was out, which is newer than
// what the read saw. ok is false when a write failed since the read began, failed
// being how many had by then: what it saw may be older than the store's, and is not
// cached.
func (c *filterCache) settle(key string, read *filterRule, failed int) (rule *filterRule, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if rule, ok := c.rules[key]; ok {
		return rule, true
	}
	if c.failed != failed {
		return nil, false
	}
	c.hold(key, read)
	return read, true
}

// Filter is the rule kept for the session key names, nil when there is none. An
// error says it cannot be read: the store does not answer, or what it holds is not
// a rule the judge can read.
func (s *Store) Filter(ctx context.Context, key string) (*filterRule, error) {
	for {
		rule, ok, failed := s.filters.remembered(key)
		if ok {
			return rule, nil
		}
		read, err := s.loadFilter(ctx, key)
		if err != nil {
			return nil, err
		}
		if rule, ok := s.filters.settle(key, read, failed); ok {
			return rule, nil
		}
	}
}

func (s *Store) loadFilter(ctx context.Context, key string) (*filterRule, error) {
	var revision, raw string
	err := s.DB.QueryRowContext(ctx, `
		select revision, rule from bridge_filters where session = $1`, key).Scan(&revision, &raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read the rule of %s: %w", key, err)
	}
	var rule filterRule
	if err := json.Unmarshal([]byte(raw), &rule); err != nil {
		return nil, fmt.Errorf("the rule of %s does not parse: %w", key, err)
	}
	rule.Revision = revision
	if err := rule.compile(); err != nil {
		return nil, fmt.Errorf("the rule of %s: %w", key, err)
	}
	return &rule, nil
}

// FilterRevision is the revision of the rule kept for the session key names, nil
// when there is none: what pull and GET /sessions/{session} echo.
func (s *Store) FilterRevision(ctx context.Context, key string) (*string, error) {
	rule, err := s.Filter(ctx, key)
	if err != nil || rule == nil {
		return nil, err
	}
	revision := rule.Revision
	return &revision, nil
}

var errRevisionConflict = errors.New("revision conflict")

// SaveFilter keeps a compiled rule as the session's, in place of any it had. With
// ifRevision, only while the rule kept is that revision: else nothing changes, and
// the answer is errRevisionConflict, also when no rule is kept.
func (s *Store) SaveFilter(ctx context.Context, key string, rule *filterRule, ifRevision *string) (err error) {
	raw, err := json.Marshal(rule)
	if err != nil {
		return err
	}
	s.filters.write.Lock()
	defer s.filters.write.Unlock()
	defer func() { s.filters.written(key, rule, err) }()
	now := s.now().UnixMilli()
	if ifRevision != nil {
		result, err := s.DB.ExecContext(ctx, `
			update bridge_filters set revision = $2, rule = $3, updated_at = $4
			where session = $1 and revision = $5`,
			key, rule.Revision, string(raw), now, *ifRevision)
		if err != nil {
			return err
		}
		if n, err := result.RowsAffected(); err != nil {
			return err
		} else if n == 0 {
			return errRevisionConflict
		}
	} else if _, err := s.DB.ExecContext(ctx, `
		insert into bridge_filters (session, revision, rule, updated_at) values ($1, $2, $3, $4)
		on conflict (session) do update
		set revision = excluded.revision, rule = excluded.rule, updated_at = excluded.updated_at`,
		key, rule.Revision, string(raw), now); err != nil {
		return err
	}
	return nil
}

// ForgetFilter drops the session's rule: after it, everything passes.
func (s *Store) ForgetFilter(ctx context.Context, key string) error {
	s.filters.write.Lock()
	defer s.filters.write.Unlock()
	_, err := s.DB.ExecContext(ctx, `delete from bridge_filters where session = $1`, key)
	s.filters.written(key, nil, err)
	return err
}

// holdFilter makes rule the session's for this process alone, when the store would
// not keep it: a pairing still judges by the rule it named. A restart forgets it,
// and its consumer, hearing connected, writes it again.
func (s *Store) holdFilter(key string, rule *filterRule) {
	s.filters.write.Lock()
	defer s.filters.write.Unlock()
	s.filters.set(key, rule)
}

// pairedRule settles the rule of a session its pairing completed (API.md, Pairing an
// account again): the one the pairing named, when it named one; else the one kept,
// when the pairing took the place of a session its owner held; else none, so a rule
// left under the key does not judge a pairing that named none.
func (m *Manager) pairedRule(ctx context.Context, session *Session, first *filterRule, replaced bool) {
	key := session.key().String()
	switch {
	case first != nil:
		if err := m.store.SaveFilter(ctx, key, first, nil); err != nil {
			m.log.Error("keeping the rule a pairing named: held in memory", "session", key, "revision", first.Revision, "error", err)
			m.store.holdFilter(key, first)
		}
		if err := m.forgetIgnored(ctx, session, first); err != nil {
			m.log.Error("clearing the activity of the chats a rule ignores", "session", key, "error", err)
		}
	case !replaced:
		if err := m.store.ForgetFilter(ctx, key); err != nil {
			m.log.Error("dropping the rule left under a key: judging without it", "session", key, "error", err)
			m.store.holdFilter(key, nil)
		}
	}
}

// restoreRule puts a session's rule back, for a pairing that failed after it named
// another; in memory alone when the store does not take it.
func (m *Manager) restoreRule(ctx context.Context, key string, rule *filterRule) {
	var err error
	if rule == nil {
		err = m.store.ForgetFilter(ctx, key)
	} else {
		err = m.store.SaveFilter(ctx, key, rule, nil)
	}
	if err != nil {
		m.log.Error("putting a session's rule back: held in memory", "session", key, "error", err)
		m.store.holdFilter(key, rule)
	}
}

// ruleUnavailable answers a call the session's rule must judge first while the
// judge cannot read it: 503 filter_unavailable, and nothing is done, as intake
// waits for the rule rather than judge without it. It clears once the rule
// reads, so a consumer tries again; a 500 would say the bridge failed.
func ruleUnavailable(w http.ResponseWriter, err error, extra map[string]any) {
	if limitedAnswer(w, err, extra) {
		return
	}
	apiError(w, http.StatusServiceUnavailable, "filter_unavailable",
		"the session's rule cannot be read: "+err.Error(), extra)
}

// handleFilter is GET /sessions/{session}/filter: the rule as stored, or
// {"revision": null} when the session has none. A locked session's rule is
// written and read all the same: it needs no keys, and its consumer writes it at
// its own start, whatever the session's state.
func (s *Server) handleFilter(w http.ResponseWriter, r *http.Request) {
	session, ok := s.resolve(w, r)
	if !ok {
		return
	}
	rule, err := s.manager().store.Filter(r.Context(), session.key().String())
	if err != nil {
		apiError(w, http.StatusInternalServerError, "", err.Error(), nil)
		return
	}
	if rule == nil {
		writeJSON(w, map[string]any{"revision": nil})
		return
	}
	writeJSON(w, rule)
}

// handleWriteFilter is PUT /sessions/{session}/filter: the consumer writes the
// session's rule, which judges what arrives after it. With if_revision, the write
// lands only while the stored rule is that revision.
func (s *Server) handleWriteFilter(w http.ResponseWriter, r *http.Request) {
	session, ok := s.resolve(w, r)
	if !ok {
		return
	}
	var req struct {
		filterRule
		IfRevision *string `json:"if_revision"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		if errors.Is(err, io.EOF) {
			err = errors.New("the rule is required")
		}
		badBody(w, err, nil)
		return
	}
	rule := &req.filterRule
	if err := rule.compile(); err != nil {
		apiError(w, http.StatusUnprocessableEntity, "invalid", err.Error(), nil)
		return
	}
	manager := s.manager()
	defer session.judges() // what is held may be judged by the new rule
	err := manager.store.SaveFilter(r.Context(), session.key().String(), rule, req.IfRevision)
	switch {
	case errors.Is(err, errRevisionConflict):
		apiError(w, http.StatusConflict, "revision_conflict",
			fmt.Sprintf("the stored rule is not revision %q", *req.IfRevision), nil)
		return
	case err != nil:
		apiError(w, http.StatusInternalServerError, "", err.Error(), nil)
		return
	}
	// a chat the rule turns away keeps no trace of its activity from now on, nor
	// what was recorded before (chats.go); the rule is kept either way, and a
	// write again clears what this one could not
	if err := manager.forgetIgnored(r.Context(), session, rule); err != nil {
		apiError(w, http.StatusInternalServerError, "", err.Error(), nil)
		return
	}
	writeJSON(w, map[string]string{"revision": rule.Revision})
}

// windowOf is a session's window in hours, 0 being the bridge's.
func (m *Manager) windowOf(hours int) time.Duration {
	if hours > 0 {
		return time.Duration(hours) * time.Hour
	}
	return m.stream.window
}
