package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/gotd/td/telegram"
	"github.com/gotd/td/tg"
)

// A chat owed a read-back (catchup.go) is read from its own history, oldest first,
// a page at a time, as the lines its messages would have been live. Where it
// stands moves with each page, in the write that lands it, so a bridge that stops
// halfway goes on from there. What cannot be read is said with a gap that names the
// chat, in the write that lets it go.

const (
	READ_BACK_PAGE = 100
	// READ_BACK_MAX is the most message numbers read back of one chat: what is older
	// is said with a gap.
	READ_BACK_MAX = 5000
	// READ_BACK_RETRY is the wait before a read-back that failed is taken up again, and
	// READ_BACK_TRIES how many times one that Telegram does not refuse may fail before
	// it is let go.
	READ_BACK_RETRY = time.Minute
	READ_BACK_TRIES = 30
)

// readChatsBack reads back whatever the session is owed, now and whenever more is,
// until ctx ends.
func (m *Manager) readChatsBack(ctx context.Context, session *Session) {
	for {
		again := make(<-chan time.Time)
		if err := m.readBackAll(ctx, session); err != nil {
			if ctx.Err() != nil {
				return
			}
			m.log.Warn("a chat is not read back yet", "session", session.key(), "again_in", READ_BACK_RETRY, "error", err)
			again = time.After(READ_BACK_RETRY)
		}
		select {
		case <-ctx.Done():
			return
		case <-session.owed:
		case <-again:
		}
	}
}

// readBackAll reads back each chat the session is owed. One that fails is left for the
// next time, and the others are read: an error is that some are owed still.
func (m *Manager) readBackAll(ctx context.Context, session *Session) error {
	owed, err := m.store.readBacks(ctx, session.key().String())
	if err != nil {
		return err
	}
	var failed []error
	for _, one := range owed {
		if err := m.readChatBack(ctx, session, one); err != nil {
			failed = append(failed, fmt.Errorf("%s: %w", one.chat, err))
			if ctx.Err() != nil {
				break
			}
			if err := m.failedReadBack(ctx, session, one, err); err != nil {
				failed = append(failed, err)
			}
		}
	}
	return errors.Join(failed...)
}

// failedReadBack counts a read-back's failure, and lets the chat go with a gap at its
// READ_BACK_TRIES'th. A link that is down, a rule that does not read and a store that
// does not answer say nothing of the chat, and are not counted.
func (m *Manager) failedReadBack(ctx context.Context, session *Session, owed readBack, cause error) error {
	if errors.Is(cause, errNotConnected) || errors.Is(cause, errUnjudged) || telegram.IsAuthLost(cause) || m.takesWrites(ctx, session) != nil {
		return nil
	}
	if owed.tries+1 >= READ_BACK_TRIES {
		return m.letReadBackGo(ctx, session, owed, cause)
	}
	_, err := m.store.DB.ExecContext(ctx, `
		update bridge_readbacks set tries = tries + 1 where session = $1 and chat = $2`, session.key().String(), owed.chat)
	return err
}

// letReadBackGo ends a read-back with a gap that names its chat.
func (m *Manager) letReadBackGo(ctx context.Context, session *Session, owed readBack, cause error) error {
	m.log.Error("a chat cannot be read back", "session", session.key(), "chat", owed.chat, "error", cause)
	lost := loss{from: owed.since, to: m.now()}
	lost.chat(owed.chat)
	if lost.from.IsZero() {
		lost.from = lost.to
	}
	return m.stream.Say(ctx, session, session.word("gap", lost.extra(gapTooLong)), settledReadBack(session.key().String(), owed))
}

// settledReadBack ends a chat's read-back, unless Telegram cut its catch-up again
// meanwhile: what was missed then is owed still, and read from where this one got to.
func settledReadBack(session string, owed readBack) func(context.Context, *sql.Tx) error {
	return func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `
			delete from bridge_readbacks where session = $1 and chat = $2 and cuts = $3`, session, owed.chat, owed.cuts)
		return err
	}
}

// readChatBack reads one chat back. An error leaves it owed.
func (m *Manager) readChatBack(ctx context.Context, session *Session, owed readBack) error {
	key := session.key().String()
	// judged before a call is made for it, and each of its messages as it lands
	r := m.newRun(session, nil, nil)
	kind, name, members, err := r.chatFacts(ctx, owed.chat)
	if err != nil {
		return err
	}
	verdict, err := m.judgeChat(ctx, session, sighting{chat: owed.chat, kind: kind, line: lineTraffic, name: name, members: members})
	if err != nil {
		return err
	}
	if !verdict.admits() {
		return m.stream.Append(ctx, session, nil, settledReadBack(key, owed))
	}
	letGo := func(cause error) error { return m.letReadBackGo(ctx, session, owed, cause) }

	if owed.until == 0 || owed.after == 0 {
		if owed.until == 0 {
			newest, err := m.newestThere(ctx, session, owed.chat, time.Time{})
			if refusedForGood(err) {
				return letGo(err)
			} else if err != nil {
				return err
			}
			owed.until = newest
		}
		if owed.after == 0 && !owed.since.IsZero() {
			before, err := m.newestThere(ctx, session, owed.chat, owed.since)
			if refusedForGood(err) {
				return letGo(err)
			} else if err != nil {
				return err
			}
			owed.after = before
		}
	}
	if owed.until-owed.after > READ_BACK_MAX {
		owed.after = owed.until - READ_BACK_MAX
		lost := loss{from: owed.since, to: m.now()}
		lost.chat(owed.chat)
		if err := m.stream.Say(ctx, session, session.word("gap", lost.extra(gapTooLong)), movedReadBack(key, owed.chat, owed.after)); err != nil {
			return err
		}
	}
	for owed.after < owed.until {
		page, err := m.historyAfter(ctx, session, owed.chat, owed.after)
		if refusedForGood(err) {
			return letGo(err)
		} else if err != nil {
			return err
		}
		next := owed.after
		var missed []tg.MessageClass
		for _, msg := range page.GetMessages() {
			if id := msg.GetID(); id > owed.after && id <= owed.until {
				missed, next = append(missed, msg), max(next, id)
			}
		}
		if len(missed) == 0 {
			break
		}
		slices.SortFunc(missed, func(a, b tg.MessageClass) int { return a.GetID() - b.GetID() })
		if err := m.landReadBack(ctx, session, owed.chat, page, missed, next); err != nil {
			return err
		}
		owed.after = next
	}
	m.log.Info("a chat is read back", "session", session.key(), "chat", owed.chat, "through", owed.until)
	return m.stream.Append(ctx, session, nil, settledReadBack(key, owed))
}

// landReadBack writes a page of what was missed, but for what came live meanwhile.
func (m *Manager) landReadBack(
	ctx context.Context, session *Session, chat string, page tg.ModifiedMessagesMessages, missed []tg.MessageClass, next int,
) error {
	if err := session.peers.meet(ctx, page.GetUsers(), page.GetChats()); err != nil {
		return err
	}
	session.taking.Lock()
	defer session.taking.Unlock()
	r := m.newRun(session, page.GetUsers(), page.GetChats())
	for _, msg := range missed {
		have, err := r.indexed(ctx, messageKey{chat, msg.GetID()})
		if err != nil {
			return err
		}
		if have != nil && have.said { // an edit alone may have come of one that did not
			continue
		}
		if err := m.takeOrHold(ctx, r, &tg.UpdateNewChannelMessage{Message: msg}); err != nil {
			return err
		}
		if msg, ok := msg.(*tg.Message); ok {
			if set, reacted := msg.GetReactions(); reacted {
				if err := m.takeOrHold(ctx, r, &tg.UpdateMessageReactions{Peer: msg.PeerID, MsgID: msg.ID, Reactions: set}); err != nil {
					return err
				}
			}
		}
	}
	r.writes = append(r.writes, movedReadBack(session.key().String(), chat, next))
	return r.write(ctx, nil)
}

// historyAfter is the page of a chat's history just past a message, waiting out
// whatever flood.
func (m *Manager) historyAfter(ctx context.Context, session *Session, chat string, after int) (tg.ModifiedMessagesMessages, error) {
	return m.history(ctx, session, chat, m.patient, tg.MessagesGetHistoryRequest{
		OffsetID: after + 1, AddOffset: -READ_BACK_PAGE, Limit: READ_BACK_PAGE,
	})
}

// newestThere is the number of a chat's newest message, or of its newest before a
// time; 0 when it has none.
func (m *Manager) newestThere(ctx context.Context, session *Session, chat string, before time.Time) (int, error) {
	req := tg.MessagesGetHistoryRequest{Limit: 1}
	if !before.IsZero() {
		req.OffsetDate = int(before.Unix())
	}
	page, err := m.history(ctx, session, chat, m.patient, req)
	if err != nil {
		return 0, err
	}
	newest := 0
	for _, msg := range page.GetMessages() {
		newest = max(newest, msg.GetID())
	}
	return newest, nil
}

// calls is how a call is made under an account's limits: limited, or patient.
type calls func(ctx context.Context, session *Session, family callFamily, call func(context.Context) error) error

func (m *Manager) history(
	ctx context.Context, session *Session, chat string, under calls, req tg.MessagesGetHistoryRequest,
) (tg.ModifiedMessagesMessages, error) {
	api, err := session.api()
	if err != nil {
		return nil, err
	}
	if req.Peer, err = session.peers.input(ctx, chat); err != nil {
		return nil, err
	}
	var answer tg.MessagesMessagesClass
	if err := under(ctx, session, familyHistory, func(ctx context.Context) (err error) {
		answer, err = api.MessagesGetHistory(ctx, &req)
		return err
	}); err != nil {
		return nil, err
	}
	page, ok := answer.AsModified()
	if !ok {
		return &tg.MessagesMessages{}, nil
	}
	return page, nil
}
