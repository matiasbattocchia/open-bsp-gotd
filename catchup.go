package main

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/gotd/td/telegram/updates"
	"github.com/gotd/td/tg"
)

// Catch-up is Telegram's: gotd asks for whatever happened since the place the
// session's store says it reached (sync_state.go), on every connect and whenever a
// number is missing. Twice Telegram answers that it will not say it all, and gotd
// then takes the new place and goes on:
//
//   - a `-100` chat too far behind (channelDifferenceTooLong). Its history has what
//     was missed, so it is read back from there; what is owed is written before gotd
//     takes the new place, so a bridge that stops halfway takes it up again;
//   - the account's own sequence (differenceTooLong), or a place Telegram no longer
//     accepts. No call answers what was missed, so a gap says it, in any chat.
//
// catchUp stands between gotd's update manager and Telegram to do that, and to wait
// out every flood: a catch-up must not fail.
type catchUp struct {
	m       *Manager
	session *Session
	api     *tg.Client
}

var _ updates.API = (*catchUp)(nil)

// UpdatesGetState is asked for a session that has no place yet, and for one whose
// place Telegram refused: the second loses what happened since.
func (c *catchUp) UpdatesGetState(ctx context.Context) (state *tg.UpdatesState, err error) {
	err = c.m.patient(ctx, c.session, familySync, func(ctx context.Context) error {
		state, err = c.api.UpdatesGetState(ctx)
		return err
	})
	if err != nil {
		return nil, err
	}
	return state, c.sayCut(ctx)
}

func (c *catchUp) UpdatesGetDifference(ctx context.Context, req *tg.UpdatesGetDifferenceRequest) (diff tg.UpdatesDifferenceClass, err error) {
	err = c.m.patient(ctx, c.session, familySync, func(ctx context.Context) error {
		diff, err = c.api.UpdatesGetDifference(ctx, req)
		return err
	})
	if err != nil {
		return nil, err
	}
	if _, cut := diff.(*tg.UpdatesDifferenceTooLong); cut {
		err = c.sayCut(ctx)
	}
	return diff, err
}

// sayCut says that Telegram did not tell everything since the session's place: a
// gap in any chat, from then to now. A session with no place yet missed nothing.
func (c *catchUp) sayCut(ctx context.Context) error {
	since, err := c.session.sync.since(ctx)
	if err != nil || since.IsZero() {
		return err
	}
	c.m.log.Warn("Telegram's catch-up was cut short", "session", c.session.key(), "since", since)
	return c.m.sayGap(ctx, c.session, gapTooLong, loss{from: since, to: c.m.now(), anyChat: true})
}

// sayGap writes a gap in the session's stream, however long the store takes.
func (m *Manager) sayGap(ctx context.Context, session *Session, cause string, lost loss) error {
	return m.persist(ctx, "gap", func(ctx context.Context) error {
		return m.outbox.Say(ctx, session, session.word("gap", lost.extra(cause)))
	})
}

func (c *catchUp) UpdatesGetChannelDifference(
	ctx context.Context, req *tg.UpdatesGetChannelDifferenceRequest,
) (diff tg.UpdatesChannelDifferenceClass, err error) {
	err = c.m.patient(ctx, c.session, familySync, func(ctx context.Context) error {
		diff, err = c.api.UpdatesGetChannelDifference(ctx, req)
		return err
	})
	if err != nil {
		return nil, err
	}
	if long, cut := diff.(*tg.UpdatesChannelDifferenceTooLong); cut {
		if channel, ok := req.Channel.(*tg.InputChannel); ok {
			err = c.m.oweReadBack(ctx, c.session, channel.ChannelID, long)
		}
	}
	return diff, err
}

// readBack is what a session has to read back of a `-100` chat: the messages past
// after, or, of a chat the bridge had seen no message in, those since then; through
// until, the newest there was when Telegram cut the catch-up, 0 for the newest there
// is. Cuts tells a catch-up cut again while it was read from the one it was read for,
// and tries is how often it failed.
type readBack struct {
	chat  string
	after int
	since time.Time
	until int
	cuts  int
	tries int
}

// oweReadBack notes that a chat is to be read back, before gotd passes over what
// was missed. A chat still owed one from before keeps where that starts, and goes
// on to the new end.
func (m *Manager) oweReadBack(ctx context.Context, session *Session, channelID int64, long *tg.UpdatesChannelDifferenceTooLong) error {
	owed := readBack{chat: channelAddress(channelID)}
	if dialog, ok := long.Dialog.(*tg.Dialog); ok {
		owed.until = dialog.TopMessage
	}
	if err := m.persist(ctx, "peers", func(ctx context.Context) error {
		return session.peers.meet(ctx, long.Users, long.Chats)
	}); err != nil {
		return err
	}
	// The chat's own time, not the account's: by now the account may have been told
	// everything up to this moment, and this chat was not.
	since, err := session.sync.channelSince(ctx, channelID)
	if err == nil && since.IsZero() {
		since, err = session.sync.since(ctx)
	}
	if err != nil {
		return err
	}
	owed.since = since
	if err := m.persist(ctx, "read-back", func(ctx context.Context) error {
		known, err := m.knownChat(ctx, session, owed.chat)
		if err != nil {
			return err
		}
		owed.after = known.newest
		return m.store.saveReadBack(ctx, session.key().String(), owed)
	}); err != nil {
		return err
	}
	m.log.Info("a chat is too far behind, and is read back", "session", session.key(), "chat", owed.chat, "after", owed.after, "until", owed.until)
	session.owes()
	return nil
}

// owes wakes whoever reads the session's chats back.
func (s *Session) owes() {
	select {
	case s.owed <- struct{}{}:
	default:
	}
}

func (s *Store) saveReadBack(ctx context.Context, session string, owed readBack) error {
	_, err := s.DB.ExecContext(ctx, `
		insert into bridge_readbacks (session, chat, after_message, since_at, until_message) values ($1, $2, $3, $4, $5)
		on conflict (session, chat) do update set until_message = excluded.until_message, cuts = bridge_readbacks.cuts + 1`,
		session, owed.chat, owed.after, millis(owed.since), owed.until)
	return err
}

// readBacks are what a session still has to read back.
func (s *Store) readBacks(ctx context.Context, session string) ([]readBack, error) {
	rows, err := s.DB.QueryContext(ctx, `
		select chat, after_message, since_at, until_message, cuts, tries from bridge_readbacks
		where session = $1 order by tries, chat`, session)
	if err != nil {
		return nil, fmt.Errorf("read what is to be read back: %w", err)
	}
	defer rows.Close()
	var owed []readBack
	for rows.Next() {
		var (
			one   readBack
			since int64
		)
		if err := rows.Scan(&one.chat, &one.after, &since, &one.until, &one.cuts, &one.tries); err != nil {
			return nil, err
		}
		one.since = fromMillis(since)
		owed = append(owed, one)
	}
	return owed, rows.Err()
}

// movedReadBack moves where a chat's read-back stands, as each page lands.
func movedReadBack(session, chat string, after int) func(context.Context, *sql.Tx) error {
	return func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `
			update bridge_readbacks set after_message = $3 where session = $1 and chat = $2`, session, chat, after)
		return err
	}
}

// lostChannel is Telegram saying the account may no longer read a `-100` chat: it
// is followed no more.
func (m *Manager) lostChannel(session *Session, channelID int64) {
	if err := session.sync.unfollow(m.life, channelID); err != nil {
		m.log.Error("a chat the account lost is still followed", "session", session.key(), "error", err)
	}
}
