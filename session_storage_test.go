package main

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/gotd/td/session"
)

// authRowOf answers a session's row as stored.
func authRowOf(t *testing.T, store *Store, name string) (kind string, data []byte, updated int64) {
	t.Helper()
	if err := store.DB.QueryRow(`select sealer, data, updated_at from bridge_auth where session = $1`, name).
		Scan(&kind, &data, &updated); err != nil {
		t.Fatal(err)
	}
	return kind, data, updated
}

func gotdSession() *session.Data {
	return &session.Data{DC: 2, Addr: "149.154.167.50:443", AuthKey: bytes.Repeat([]byte{7}, 256),
		AuthKeyID: []byte{1, 2, 3, 4, 5, 6, 7, 8}, Salt: 42}
}

// A store with no row for a session answers gotd "not found", the one answer on
// which gotd makes a new auth key: right for a pairing, and for nothing else.
func TestASessionWithNoRowIsNotFound(t *testing.T) {
	store := sqliteStore(t, filepath.Join(t.TempDir(), "gotd.db"), "", nil)
	defer store.Close()
	if _, err := store.Session("acme", "777000111").LoadSession(context.Background()); !errors.Is(err, session.ErrNotFound) {
		t.Errorf("no row: %v, want session.ErrNotFound", err)
	}
}

// A session gotd saves comes back as it saved it, sealed at rest under the
// sealer's kind: the row holds no auth key in the clear.
func TestASealedSessionLoadsAsGotdSavedIt(t *testing.T) {
	ctx := context.Background()
	sealer := &fileSealer{path: writeKey(t, t.TempDir(), "key")}
	store := sqliteStore(t, filepath.Join(t.TempDir(), "gotd.db"), sealerFile, sealer)
	defer store.Close()

	saved := gotdSession()
	if err := (&session.Loader{Storage: store.Session("acme", "777000111")}).Save(ctx, saved); err != nil {
		t.Fatalf("Save: %v", err)
	}
	kind, data, _ := authRowOf(t, store, "777000111@acme")
	if kind != sealerFile || bytes.Contains(data, saved.AuthKey[:32]) {
		t.Errorf("the row is %q and holds the auth key in the clear: %v", kind, bytes.Contains(data, saved.AuthKey[:32]))
	}
	// a storage that never saw it, as after a restart
	loaded, err := (&session.Loader{Storage: store.Session("acme", "777000111")}).Load(ctx)
	if err != nil || loaded.DC != saved.DC || !bytes.Equal(loaded.AuthKey, saved.AuthKey) || loaded.Salt != saved.Salt {
		t.Errorf("Load: %+v %v", loaded, err)
	}
}

// Keys that do not open are never taken for no session, and never written over:
// a sealed row moved onto another owner's session, and a row sealed while the
// sealer is now unset, each answer an error that is not session.ErrNotFound, and
// a save over them is refused, the row unchanged. Told "not found", gotd would
// make a fresh auth key and save it over the account's real one.
func TestKeysThatDoNotOpenAreNeverReplaced(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "gotd.db")
	sealer := &fileSealer{path: writeKey(t, t.TempDir(), "key")}
	store := sqliteStore(t, path, sealerFile, sealer)
	if err := store.Session("acme", "777000111").StoreSession(ctx, []byte(`{"Version":1}`)); err != nil {
		t.Fatal(err)
	}
	kind, sealed, _ := authRowOf(t, store, "777000111@acme")
	if err := store.writeAuth(ctx, store.DB, "777000111@other", kind, sealed); err != nil {
		t.Fatal(err)
	}

	check := func(store *Store, owner string) {
		t.Helper()
		name := "777000111@" + owner
		_, before, _ := authRowOf(t, store, name)
		storage := store.Session(owner, "777000111")
		_, err := storage.LoadSession(ctx)
		if !errors.Is(err, errKeysUnavailable) || errors.Is(err, session.ErrNotFound) {
			t.Errorf("%s: load answered %v, want keys unavailable", name, err)
		}
		if err := storage.StoreSession(ctx, []byte(`{"Version":1,"Data":{"DC":4}}`)); err == nil {
			t.Errorf("%s: a save wrote over keys that do not open", name)
		}
		if _, after, _ := authRowOf(t, store, name); !bytes.Equal(before, after) {
			t.Errorf("%s: the row changed", name)
		}
	}
	check(store, "other") // bound to acme's session, it does not open as other's
	store.Close()

	unsealed := sqliteStore(t, path, "", nil) // SEALER removed with keys still sealed
	defer unsealed.Close()
	check(unsealed, "acme")
}

// gotd saves at every connect: a save of what the row holds writes nothing, so
// a reconnect neither calls the sealer nor touches the store.
func TestAnUnchangedSaveWritesNothing(t *testing.T) {
	ctx := context.Background()
	store := sqliteStore(t, filepath.Join(t.TempDir(), "gotd.db"), "", nil)
	defer store.Close()
	store.now = func() time.Time { return time.Unix(1000, 0) }
	if err := store.Session("acme", "777000111").StoreSession(ctx, []byte("a")); err != nil {
		t.Fatal(err)
	}
	store.now = func() time.Time { return time.Unix(2000, 0) }
	storage := store.Session("acme", "777000111")
	if err := storage.StoreSession(ctx, []byte("a")); err != nil {
		t.Fatal(err)
	}
	if _, _, updated := authRowOf(t, store, "777000111@acme"); updated != 1000 {
		t.Errorf("an unchanged save wrote the row (updated_at %d)", updated)
	}
	if err := storage.StoreSession(ctx, []byte("b")); err != nil {
		t.Fatal(err)
	}
	if _, data, updated := authRowOf(t, store, "777000111@acme"); updated != 2000 || string(data) != "b" {
		t.Errorf("a changed save: %q at %d", data, updated)
	}
}

// A sealer set on a store that has sessions seals them at the next start, and
// they load as before; `bridge unseal` writes them back in the clear, and keeps
// sealed, counted, a session whose keys do not open. The same goes for the logins no
// session holds, each by its own keys.
func TestASealerSetLaterSealsAndUnsealWritesBack(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "gotd.db")
	clear := sqliteStore(t, path, "", nil)
	for _, owner := range []string{"acme", "other"} {
		if err := clear.Session(owner, "777000111").StoreSession(ctx, []byte("keys of "+owner)); err != nil {
			t.Fatal(err)
		}
	}
	// two logins acme's account had, which no session holds
	for _, device := range []string{"d1", "d2"} {
		if err := clear.keepUnheld(ctx, clear.DB, unheldLogin{
			device: device, bound: sessionKey{owner: "acme", address: "777000111"}, data: []byte("keys of " + device),
		}); err != nil {
			t.Fatal(err)
		}
	}
	clear.Close()

	sealer := &fileSealer{path: writeKey(t, t.TempDir(), "key")}
	store := sqliteStore(t, path, sealerFile, sealer)
	if sealed, err := store.SealClear(ctx); err != nil || sealed != 4 {
		t.Fatalf("SealClear: %d %v", sealed, err)
	}
	logins := func(kind string) {
		t.Helper()
		for _, device := range []string{"d1", "d2"} {
			login, err := store.unheld(ctx, device)
			if err != nil || login == nil || login.kind != kind {
				t.Fatalf("the login %s: %+v %v", device, login, err)
			}
			data, err := store.open(ctx, login.kind, login.data, sealAAD(login.bound.owner, login.bound.address))
			if err != nil || string(data) != "keys of "+device {
				t.Errorf("the login %s, %q: %q %v", device, kind, data, err)
			}
		}
	}
	logins(sealerFile)
	if kind, data, _ := authRowOf(t, store, "777000111@acme"); kind != sealerFile || string(data) == "keys of acme" {
		t.Errorf("acme's row after the start: %q %q", kind, data)
	}
	if data, err := store.Session("acme", "777000111").LoadSession(ctx); err != nil || string(data) != "keys of acme" {
		t.Errorf("acme's session after sealing: %q %v", data, err)
	}

	// other's row moved under another owner's name no longer opens
	_, acme, _ := authRowOf(t, store, "777000111@acme")
	if _, err := store.DB.Exec(`update bridge_auth set data = $1 where session = $2`, acme, "777000111@other"); err != nil {
		t.Fatal(err)
	}
	opened, kept, err := store.Unseal(ctx)
	if err != nil || opened != 3 || kept != 1 {
		t.Errorf("Unseal: %d opened, %d kept, %v", opened, kept, err)
	}
	logins("")
	if kind, data, _ := authRowOf(t, store, "777000111@acme"); kind != "" || string(data) != "keys of acme" {
		t.Errorf("acme's row after unseal: %q %q", kind, data)
	}
	if kind, _, _ := authRowOf(t, store, "777000111@other"); kind != sealerFile {
		t.Errorf("other's row, whose keys do not open, was unsealed as %q", kind)
	}
	store.Close()
}

// Keys a start finds in the clear, and does not seal, stay there and work, when it is not
// the store that failed: the sealer does not answer, or the row changed meanwhile and holds
// other keys than the copy was made of, which is not kept. The next start seals what it
// finds. Catches a start that ends for its KMS, and a sealed copy of keys that are no more
// written over the ones there are.
func TestKeysAStartDoesNotSealStayInTheClearAndWork(t *testing.T) {
	const key = "777000111@acme"
	ctx := context.Background()
	for _, tc := range []struct {
		name, left string
		meanwhile  func(*Store) error // as the copy is sealed
	}{
		{"the sealer fails", "keys", func(*Store) error { return errSealerDown }},
		{"the row changes", "newer keys", func(store *Store) error {
			return store.writeAuth(ctx, store.DB, key, "", []byte("newer keys"))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, sealer := openTestStore(t, testDSN(t)), &fileSealer{path: writeKey(t, t.TempDir(), "key")}
			defer store.Close()
			if err := store.writeAuth(ctx, store.DB, key, "", []byte("keys")); err != nil {
				t.Fatal(err)
			}
			starts := func(with Sealer, seals int, kind string) {
				t.Helper()
				store.sealer, store.sealerKind = with, sealerFile
				if sealed, err := store.SealClear(ctx); err != nil || sealed != seals {
					t.Errorf("%d sealed (%v), want %d", sealed, err, seals)
				}
				if got, _, _ := authRowOf(t, store, key); got != kind {
					t.Errorf("the row is sealed by %q, want %q", got, kind)
				}
				if got, err := store.Session("acme", "777000111").LoadSession(ctx); err != nil || string(got) != tc.left {
					t.Errorf("the session loads %q (%v), want %q", got, err, tc.left)
				}
			}
			starts(sealerAfter{sealer, func() error { return tc.meanwhile(store) }}, 0, "")
			starts(sealer, 1, sealerFile)
		})
	}
}

// `bridge unseal` keeps a row that changed while its keys were opened, as it does one whose
// keys do not open, and counts it. Catches keys that are no more written in the clear over
// the ones there are, and a row left sealed that unseal says it opened.
func TestUnsealKeepsARowThatChangedMeanwhile(t *testing.T) {
	ctx := context.Background()
	store, sealer := openTestStore(t, testDSN(t)), &fileSealer{path: writeKey(t, t.TempDir(), "key")}
	defer store.Close()
	store.sealer, store.sealerKind = sealer, sealerFile
	if err := store.Session("acme", "777000111").StoreSession(ctx, []byte("keys")); err != nil {
		t.Fatal(err)
	}
	newer, err := sealer.Seal(ctx, []byte("newer keys"), sealAAD("acme", "777000111"))
	if err != nil {
		t.Fatal(err)
	}
	store.sealer = sealerAfter{sealer, func() error {
		return store.writeAuth(ctx, store.DB, "777000111@acme", sealerFile, newer)
	}}
	if opened, kept, err := store.Unseal(ctx); err != nil || opened != 0 || kept != 1 {
		t.Errorf("%d opened, %d kept (%v)", opened, kept, err)
	}
	store.sealer = sealer
	if kind, _, _ := authRowOf(t, store, "777000111@acme"); kind != sealerFile {
		t.Errorf("the row is sealed by %q", kind)
	}
	if got, err := store.Session("acme", "777000111").LoadSession(ctx); err != nil || string(got) != "newer keys" {
		t.Errorf("the session loads %q (%v)", got, err)
	}
}

// sealerAfter is a sealer that has first run before each call, and fails when it does.
type sealerAfter struct {
	Sealer
	first func() error
}

func (s sealerAfter) Seal(ctx context.Context, plaintext, aad []byte) ([]byte, error) {
	if err := s.first(); err != nil {
		return nil, err
	}
	return s.Sealer.Seal(ctx, plaintext, aad)
}

func (s sealerAfter) Open(ctx context.Context, sealed, aad []byte) ([]byte, error) {
	if err := s.first(); err != nil {
		return nil, err
	}
	return s.Sealer.Open(ctx, sealed, aad)
}

// On Postgres the same: a session saves sealed, loads as saved, and a save of
// what the row holds writes nothing. Runs with TEST_POSTGRES_URL.
func TestASealedSessionOnPostgres(t *testing.T) {
	url := os.Getenv("TEST_POSTGRES_URL")
	if url == "" {
		t.Skip("TEST_POSTGRES_URL is not set")
	}
	ctx := context.Background()
	store, err := OpenStore(ctx, url, sealerFile, &fileSealer{path: writeKey(t, t.TempDir(), "key")}, quiet)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if _, err := store.DB.Exec(`delete from bridge_auth where session = $1`, "777000111@acme"); err != nil {
		t.Fatal(err)
	}
	saved := gotdSession()
	if err := (&session.Loader{Storage: store.Session("acme", "777000111")}).Save(ctx, saved); err != nil {
		t.Fatalf("Save: %v", err)
	}
	if kind, data, _ := authRowOf(t, store, "777000111@acme"); kind != sealerFile || bytes.Contains(data, saved.AuthKey[:32]) {
		t.Errorf("the row is %q, the auth key in the clear: %v", kind, bytes.Contains(data, saved.AuthKey[:32]))
	}
	loaded, err := (&session.Loader{Storage: store.Session("acme", "777000111")}).Load(ctx)
	if err != nil || !bytes.Equal(loaded.AuthKey, saved.AuthKey) {
		t.Errorf("Load: %v", err)
	}
}
