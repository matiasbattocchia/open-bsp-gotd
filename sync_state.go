package main

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"github.com/gotd/td/telegram/updates"
)

// Where a session is in Telegram's updates: the account's own sequence (pts, qts,
// date, seq) and each `-100` chat's (pts). gotd's update manager writes a place
// only after the bridge's handler returned, which it does once every item of the
// updates before it is in the store. So whatever the store says was reached was
// written, and a bridge that stops anywhere asks Telegram again for the rest.
//
// None of these writes is ever given up: a place not written would only bring
// updates again, but a write that fails stops gotd's manager, and the session with
// it. So each is tried until it lands (Manager.persist).

// PERSIST_RETRY is the first wait before a write that failed is tried again, and
// PERSIST_RETRY_MAX what the wait doubles up to.
var (
	PERSIST_RETRY     = 200 * time.Millisecond
	PERSIST_RETRY_MAX = 15 * time.Second
)

// persist runs write until it succeeds, or ctx ends: what intake writes must land,
// however long the store takes, since what brought it is let go after. A word of a session
// that is gone never will (Stream.Say).
func (m *Manager) persist(ctx context.Context, what string, write func(context.Context) error) error {
	for wait := PERSIST_RETRY; ; wait = min(2*wait, PERSIST_RETRY_MAX) {
		err := write(ctx)
		if err == nil || errors.Is(err, errSessionGone) {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		m.log.Error("a write failed, and is tried again", "write", what, "error", err)
		if err := sleep(ctx, wait); err != nil {
			return err
		}
	}
}

// syncStore is gotd's update state for one session.
type syncStore struct {
	m       *Manager
	session string // <address>@<owner>
}

var _ updates.StateStorage = (*syncStore)(nil)

func (s *syncStore) set(ctx context.Context, statement string, args ...any) error {
	return s.m.persist(ctx, "update state", func(ctx context.Context) error {
		_, err := s.m.store.DB.ExecContext(ctx, statement, append([]any{s.session}, args...)...)
		return err
	})
}

func (s *syncStore) GetState(ctx context.Context, _ int64) (state updates.State, found bool, err error) {
	err = s.m.persist(ctx, "read of the update state", func(ctx context.Context) error {
		err := s.m.store.DB.QueryRowContext(ctx, `select pts, qts, date, seq from bridge_sync where session = $1`, s.session).
			Scan(&state.Pts, &state.Qts, &state.Date, &state.Seq)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		found = err == nil
		return err
	})
	return state, found, err
}

func (s *syncStore) SetState(ctx context.Context, _ int64, state updates.State) error {
	return s.set(ctx, `
		insert into bridge_sync (session, pts, qts, date, seq) values ($1, $2, $3, $4, $5)
		on conflict (session) do update set pts = excluded.pts, qts = excluded.qts, date = excluded.date, seq = excluded.seq`,
		state.Pts, state.Qts, state.Date, state.Seq)
}

func (s *syncStore) SetPts(ctx context.Context, _ int64, pts int) error {
	return s.set(ctx, `update bridge_sync set pts = $2 where session = $1`, pts)
}

func (s *syncStore) SetQts(ctx context.Context, _ int64, qts int) error {
	return s.set(ctx, `update bridge_sync set qts = $2 where session = $1`, qts)
}

func (s *syncStore) SetDate(ctx context.Context, _ int64, date int) error {
	return s.set(ctx, `update bridge_sync set date = $2 where session = $1`, date)
}

func (s *syncStore) SetSeq(ctx context.Context, _ int64, seq int) error {
	return s.set(ctx, `update bridge_sync set seq = $2 where session = $1`, seq)
}

func (s *syncStore) SetDateSeq(ctx context.Context, _ int64, date, seq int) error {
	return s.set(ctx, `update bridge_sync set date = $2, seq = $3 where session = $1`, date, seq)
}

func (s *syncStore) GetChannelPts(ctx context.Context, _, channelID int64) (pts int, found bool, err error) {
	err = s.m.persist(ctx, "read of a chat's update state", func(ctx context.Context) error {
		err := s.m.store.DB.QueryRowContext(ctx, `
			select pts from bridge_sync_chats where session = $1 and channel = $2`, s.session, channelID).Scan(&pts)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		found = err == nil
		return err
	})
	return pts, found, err
}

func (s *syncStore) SetChannelPts(ctx context.Context, _, channelID int64, pts int) error {
	return s.set(ctx, `
		insert into bridge_sync_chats (session, channel, pts, at) values ($1, $2, $3, $4)
		on conflict (session, channel) do update set pts = excluded.pts, at = excluded.at`, channelID, pts, millis(s.m.now()))
}

// ForEachChannels names every chat the session follows. They are read whole
// first: a SQLite store has one connection, and f reads the store too.
func (s *syncStore) ForEachChannels(ctx context.Context, _ int64, f func(ctx context.Context, channelID int64, pts int) error) error {
	type place struct {
		channel int64
		pts     int
	}
	var places []place
	if err := s.m.persist(ctx, "read of the chats followed", func(ctx context.Context) error {
		places = nil
		rows, err := s.m.store.DB.QueryContext(ctx, `
			select channel, pts from bridge_sync_chats where session = $1 order by channel`, s.session)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var p place
			if err := rows.Scan(&p.channel, &p.pts); err != nil {
				return err
			}
			places = append(places, p)
		}
		return rows.Err()
	}); err != nil {
		return err
	}
	for _, p := range places {
		if err := f(ctx, p.channel, p.pts); err != nil {
			return err
		}
	}
	return nil
}

// follow makes the session follow a `-100` chat from pts, unless it does already:
// a chat no update has named yet, that the chat list did. What is posted in it
// while the bridge is away is caught up then, as any followed chat's. What is to be
// read back of it, nil for nothing, is written with it: a try that finds the chat
// there, as one after a write whose answer was lost does, leaves nothing out.
func (s *syncStore) follow(ctx context.Context, channelID int64, pts int, owed *readBack) error {
	return s.m.persist(ctx, "chat followed", func(ctx context.Context) error {
		tx, err := s.m.store.DB.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		result, err := tx.ExecContext(ctx, `
			insert into bridge_sync_chats (session, channel, pts, at) values ($1, $2, $3, $4) on conflict (session, channel) do nothing`,
			s.session, channelID, pts, millis(s.m.now()))
		if err != nil {
			return err
		}
		if n, err := result.RowsAffected(); err != nil || n == 0 {
			return err
		}
		if owed != nil {
			if err := saveReadBack(ctx, tx, s.session, *owed); err != nil {
				return err
			}
		}
		return tx.Commit()
	})
}

// unfollow forgets the place of a chat the account lost: if it comes back to it,
// it starts from there.
func (s *syncStore) unfollow(ctx context.Context, channelID int64) error {
	return s.set(ctx, `delete from bridge_sync_chats where session = $1 and channel = $2`, channelID)
}

// channelSince is when the session was last told of a `-100` chat, or began to follow
// it: what was said in it later, the bridge may not have heard. The zero time while it
// follows no such chat.
func (s *syncStore) channelSince(ctx context.Context, channelID int64) (since time.Time, err error) {
	err = s.m.persist(ctx, "read of a chat's update state", func(ctx context.Context) error {
		var at int64
		err := s.m.store.DB.QueryRowContext(ctx, `
			select at from bridge_sync_chats where session = $1 and channel = $2`, s.session, channelID).Scan(&at)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		since = fromMillis(at)
		return err
	})
	return since, err
}

// since is when the session's update state stood, the zero time while it has none.
func (s *syncStore) since(ctx context.Context) (time.Time, error) {
	state, found, err := s.GetState(ctx, 0)
	if err != nil || !found || state.Date == 0 {
		return time.Time{}, err
	}
	return time.Unix(int64(state.Date), 0), nil
}
