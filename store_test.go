package main

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// sqliteStore opens the SQLite store at path, sealed by sealer.
func sqliteStore(t *testing.T, path, kind string, sealer Sealer) *Store {
	t.Helper()
	store, err := OpenStore(context.Background(), "file:"+path, kind, sealer, quiet)
	if err != nil {
		t.Fatal(err)
	}
	return store
}

// One process at a time holds a store: a second one waits, touching nothing,
// until the first lets it go, then holds it. Two processes on one store would
// open the same auth keys twice, and Telegram revokes a key used by two clients
// at once. Catches a second bridge that serves beside the first.
func TestOneProcessHoldsTheStore(t *testing.T) {
	defer func(retry time.Duration) { HOLD_RETRY = retry }(HOLD_RETRY)
	HOLD_RETRY = 10 * time.Millisecond
	path := filepath.Join(t.TempDir(), "gotd.db")

	first := sqliteStore(t, path, "", nil)
	opened := make(chan *Store, 1)
	go func() {
		second, err := OpenStore(context.Background(), "file:"+path, "", nil, quiet)
		if err != nil {
			t.Error(err)
		}
		opened <- second
	}()
	select {
	case second := <-opened:
		second.Close()
		t.Fatal("a second process held the store beside the first")
	case <-time.After(200 * time.Millisecond):
	}

	first.Close()
	select {
	case second := <-opened:
		second.Close()
	case <-time.After(3 * time.Second):
		t.Fatal("the second process did not hold the store once the first let it go")
	}
}

// A process waiting for the store stops waiting when it is told to stop, and
// holds nothing.
func TestAStandbyProcessStopsWhenAsked(t *testing.T) {
	defer func(retry time.Duration) { HOLD_RETRY = retry }(HOLD_RETRY)
	HOLD_RETRY = 10 * time.Millisecond
	path := filepath.Join(t.TempDir(), "gotd.db")
	first := sqliteStore(t, path, "", nil)
	defer first.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if store, err := OpenStore(ctx, "file:"+path, "", nil, quiet); err == nil {
		store.Close()
		t.Fatal("held a store another process holds")
	}
}

// The file a DSN names is the one locked; an in-memory database is the
// process's own and needs no lock.
func TestSQLitePath(t *testing.T) {
	for dsn, want := range map[string]string{
		"file:gotd.db":                         "gotd.db",
		"file:/data/gotd.db?_pragma=x(1)":      "/data/gotd.db",
		"file:///data/gotd.db":                 "/data/gotd.db",
		"file::memory:":                        "",
		"file:shared?mode=memory&cache=shared": "",
	} {
		if got := sqlitePath(dsn); got != want {
			t.Errorf("%s: %q, want %q", dsn, got, want)
		}
	}
}

// On Postgres the hold is a session's advisory lock: a second store on the same
// database and schema waits until the first closes. Runs with TEST_POSTGRES_URL.
func TestOneProcessHoldsAPostgresStore(t *testing.T) {
	url := os.Getenv("TEST_POSTGRES_URL")
	if url == "" {
		t.Skip("TEST_POSTGRES_URL is not set")
	}
	defer func(retry time.Duration) { HOLD_RETRY = retry }(HOLD_RETRY)
	HOLD_RETRY = 10 * time.Millisecond
	first, err := OpenStore(context.Background(), url, "", nil, quiet)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	if second, err := OpenStore(ctx, url, "", nil, quiet); err == nil {
		second.Close()
		t.Fatal("a second process held the store beside the first")
	}
	first.Close()
	second, err := OpenStore(context.Background(), url, "", nil, quiet)
	if err != nil {
		t.Fatal(err)
	}
	second.Close()
}
