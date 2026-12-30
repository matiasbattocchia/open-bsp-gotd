package main

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"

	"github.com/gotd/td/session"
)

// sessionStorage is gotd's session.Storage for one session: its row of
// bridge_auth, which holds the session gotd keeps as a whole (the auth key of
// each data center the account has reached, and what goes with them), sealed
// when a sealer is set.
//
// A row whose keys do not open is the one thing it must never take for no
// session at all. Told "not found", gotd makes a fresh auth key and saves it over
// the row, and the account's real authorization is gone for good. So keys that
// do not open are an error that leaves the session locked, and no save writes
// over a row it could not read.
type sessionStorage struct {
	store   *Store
	session string // <address>@<owner>
	aad     []byte

	mu sync.Mutex
	// paired is set for a session whose row holds the authorization its pairing
	// made: the home key in it is never replaced by another (StoreSession), and
	// minted says gotd tried.
	paired bool
	minted bool
	// read is set once the row has been read; current is what it holds,
	// opened, nil while there is none; unreadable is set while it holds keys
	// that do not open, and every load reads the row again until they do.
	read       bool
	current    []byte
	unreadable error
	// unsealed is set while the sealer has yet to seal what current holds: the row has
	// the same keys, and older salts and settings beside them.
	unsealed bool
}

var _ session.Storage = (*sessionStorage)(nil)

// Session is the storage for one session's keys.
func (s *Store) Session(owner, address string) *sessionStorage {
	return &sessionStorage{store: s, session: sessionKey{owner: owner, address: address}.String(), aad: sealAAD(owner, address)}
}

// LoadSession answers what the row holds, opened; session.ErrNotFound only when
// there is no row. gotd loads at every connect, so after the first read it is
// answered from memory.
func (s *sessionStorage) LoadSession(ctx context.Context) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.readRow(ctx); err != nil {
		return nil, err
	}
	if s.current == nil {
		return nil, session.ErrNotFound
	}
	return bytes.Clone(s.current), nil
}

// StoreSession writes the session, sealed when a sealer is set. gotd saves at
// every connect whether or not anything changed: a save of what the row already
// holds writes nothing. A row that holds keys that do not open, or that cannot
// be read at all, is never written over.
//
// Neither is a paired session's key by any other. When Telegram says it does not know a
// key (its transport's 404), or that the account is at another data center
// (USER_MIGRATE), gotd makes a new one and saves it, and Telegram, asked who the new one
// is, says nobody. That is what a session ended elsewhere looks like, but also a data
// center's hiccup, and saving the new key would make the hiccup final: an authorized key
// is only ever made by a pairing. So it is let go, and minted says so: the session is
// tried again with its own key before its end is believed (link.go).
//
// A sealer out of reach does not keep a paired session from connecting: its keys are in
// the row already, and what changed beside them is held in memory and sealed later.
func (s *sessionStorage) StoreSession(ctx context.Context, data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.readRow(ctx); err != nil {
		return fmt.Errorf("refusing to write session %s over keys it cannot read: %w", s.session, err)
	}
	if s.current != nil && !s.unsealed && bytes.Equal(s.current, data) {
		return nil
	}
	held := false
	if s.paired && s.current != nil {
		if len(data) == 0 {
			return nil // a logout's wipe: the row goes with the session's (Manager.forget)
		}
		was, is := homeKey(ctx, s.current), homeKey(ctx, data)
		if !bytes.Equal(was.key, is.key) {
			s.minted = true
			return nil
		}
		held = true
	}
	kind, stored, err := s.store.seal(ctx, data, s.aad)
	if err != nil && held {
		s.store.log.Warn("a session's settings are not sealed: it goes on with the keys its row has", "session", s.session, "error", err)
		s.current, s.unsealed = bytes.Clone(data), true
		return nil
	}
	if err != nil {
		return fmt.Errorf("seal session %s: %w", s.session, err)
	}
	if err := s.store.writeAuth(ctx, s.store.DB, s.session, kind, stored); err != nil {
		return err
	}
	s.current, s.unsealed = bytes.Clone(data), false
	return nil
}

// takeMinted answers whether gotd tried to replace the session's key since it was
// last asked.
func (s *sessionStorage) takeMinted() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	minted := s.minted
	s.minted = false
	return minted
}

// authKey is a session's home data center, and its key there.
type authKey struct {
	dc      int
	key, id []byte
}

// homeKey reads a session's home key out of what gotd keeps, the zero authKey when
// it holds none.
func homeKey(ctx context.Context, data []byte) authKey {
	held, err := readSession(ctx, data)
	if err != nil {
		return authKey{}
	}
	return authKey{dc: held.DC, key: held.AuthKey, id: held.AuthKeyID}
}

// readSession reads what gotd keeps of a session.
func readSession(ctx context.Context, data []byte) (*session.Data, error) {
	held := &session.StorageMemory{}
	if err := held.StoreSession(ctx, data); err != nil {
		return nil, err
	}
	return (&session.Loader{Storage: held}).Load(ctx)
}

// writeSession is a session as gotd keeps it.
func writeSession(ctx context.Context, held *session.Data) ([]byte, error) {
	made := &session.StorageMemory{}
	if err := (&session.Loader{Storage: made}).Save(ctx, held); err != nil {
		return nil, err
	}
	return made.LoadSession(ctx)
}

// readRow reads the row once, and again while its keys do not open, since the
// key that opens them may come back, or while a paired session has none. A store
// that cannot be read is an error of its own, never remembered and never "not
// found".
func (s *sessionStorage) readRow(ctx context.Context) error {
	if s.read && s.unreadable == nil && (s.current != nil || !s.paired) {
		return nil
	}
	var (
		kind string
		data []byte
	)
	err := s.store.DB.QueryRowContext(ctx,
		`select sealer, data from bridge_auth where session = $1`, s.session).Scan(&kind, &data)
	if errors.Is(err, sql.ErrNoRows) {
		s.read, s.current, s.unreadable = true, nil, nil
		return nil
	}
	if err != nil {
		return fmt.Errorf("read session %s: %w", s.session, err)
	}
	opened, err := s.store.open(ctx, kind, data, s.aad)
	if err != nil {
		s.read, s.current = true, nil
		s.unreadable = fmt.Errorf("session %s: %w: %w", s.session, errKeysUnavailable, err)
		return s.unreadable
	}
	s.read, s.current, s.unreadable = true, opened, nil
	return nil
}

// seal answers what a row keeps of data: sealed, with the sealer's kind, or as
// it is when no sealer is set.
func (s *Store) seal(ctx context.Context, data, aad []byte) (string, []byte, error) {
	if s.sealer == nil {
		return "", data, nil
	}
	sealed, err := s.sealer.Seal(ctx, data, aad)
	if err != nil {
		return "", nil, err
	}
	return s.sealerKind, sealed, nil
}

// open answers a row's keys in the clear: as they are when no sealer sealed
// them, else opened by the sealer, which must be the kind that sealed them.
func (s *Store) open(ctx context.Context, kind string, data, aad []byte) ([]byte, error) {
	switch {
	case kind == "":
		return data, nil
	case s.sealer == nil:
		return nil, fmt.Errorf("sealed with %s, and no SEALER is set", kind)
	case kind != s.sealerKind:
		return nil, fmt.Errorf("sealed with %s, and SEALER is %s", kind, s.sealerKind)
	}
	return s.sealer.Open(ctx, data, aad)
}

func (s *Store) writeAuth(ctx context.Context, db execer, session, kind string, data []byte) error {
	_, err := db.ExecContext(ctx, `
		insert into bridge_auth (session, sealer, data, updated_at) values ($1, $2, $3, $4)
		on conflict (session) do update
		set sealer = excluded.sealer, data = excluded.data, updated_at = excluded.updated_at`,
		session, kind, data, s.now().Unix())
	if err != nil {
		return fmt.Errorf("write session %s: %w", session, err)
	}
	return nil
}

// SealClear seals every session found in the clear, when a sealer is set: what
// a start does after SEALER is set on a store that has sessions. A row that
// changed meanwhile is left for the next start, and so is one whose seal fails:
// its keys stay in the clear, working. An error is the store's, and ends the start.
func (s *Store) SealClear(ctx context.Context) (sealed int, err error) {
	if s.sealer == nil {
		return 0, nil
	}
	rows, err := s.keyRows(ctx, `sealer = ''`)
	if err != nil {
		return 0, err
	}
	for _, row := range rows {
		key, ok := parseSessionKey(row.session)
		if !ok {
			continue
		}
		kind, data, err := s.seal(ctx, row.data, sealAAD(key.owner, key.address))
		if err != nil {
			s.log.Warn("a session's keys stay in the clear until the next start", "session", row.session, "error", err)
			continue
		}
		written, err := s.rewrite(ctx, row, kind, data)
		if err != nil {
			return sealed, fmt.Errorf("seal session %s: %w", row.session, err)
		}
		if !written {
			s.log.Warn("a session's keys changed while they were sealed: they stay in the clear until the next start", "session", row.session)
			continue
		}
		sealed++
	}
	return sealed, nil
}

// Unseal writes every sealed session back in the clear, before a sealer is
// removed (`bridge unseal`). A session whose keys do not open, or whose row changed
// meanwhile, stays sealed and is counted in kept.
func (s *Store) Unseal(ctx context.Context) (opened, kept int, err error) {
	rows, err := s.keyRows(ctx, `sealer <> ''`)
	if err != nil {
		return 0, 0, err
	}
	for _, row := range rows {
		key, ok := parseSessionKey(row.session)
		if !ok {
			kept++
			continue
		}
		clear, err := s.open(ctx, row.kind, row.data, sealAAD(key.owner, key.address))
		if err != nil {
			s.log.Error("a session's keys do not open: it stays sealed", "session", row.session, "error", err)
			kept++
			continue
		}
		written, err := s.rewrite(ctx, row, "", clear)
		if err != nil {
			return opened, kept, fmt.Errorf("unseal session %s: %w", row.session, err)
		}
		if !written {
			s.log.Error("a session's keys changed while they were opened: they are left alone", "session", row.session)
			kept++
			continue
		}
		opened++
	}
	return opened, kept, nil
}

// keyTables are the tables that hold keys, each with the column that names a row of it:
// the sessions', and those of the logins no session holds (unheld.go).
var keyTables = []struct{ name, id string }{{"bridge_auth", "session"}, {"bridge_unheld", "device"}}

// keyRow is a row of one of them. Its session is what its keys are sealed for.
type keyRow struct {
	table, id           string
	name, session, kind string
	data                []byte
}

// keyRows reads the rows of every table that holds keys, those which says.
func (s *Store) keyRows(ctx context.Context, which string) (found []keyRow, err error) {
	for _, table := range keyTables {
		rows, err := s.DB.QueryContext(ctx, `select `+table.id+`, session, sealer, data from `+table.name+` where `+which)
		if err != nil {
			return nil, fmt.Errorf("read sessions: %w", err)
		}
		defer rows.Close()
		for rows.Next() {
			row := keyRow{table: table.name, id: table.id}
			if err := rows.Scan(&row.name, &row.session, &row.kind, &row.data); err != nil {
				return nil, err
			}
			found = append(found, row)
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	return found, nil
}

// rewrite puts a row's keys as they are to be. Nothing is written, and written is false, when
// the row no longer holds the keys it was read with.
func (s *Store) rewrite(ctx context.Context, row keyRow, kind string, data []byte) (written bool, err error) {
	result, err := s.DB.ExecContext(ctx,
		`update `+row.table+` set sealer = $1, data = $2 where `+row.id+` = $3 and sealer = $4 and data = $5`,
		kind, data, row.name, row.kind, row.data)
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	return n == 1, err
}
