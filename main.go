// open-bsp-gotd: a self-hosted Telegram bridge, the Telegram twin of
// open-bsp-whatsmeow. It holds Telegram accounts through gotd
// (github.com/gotd/td) and serves them to its consumers over bridge contract
// 2.5 (API.md); what each Telegram update becomes is CONTRACT.md.
package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
)

func main() {
	log := newLogger(os.Stderr, os.Getenv("LOG_LEVEL"))

	// `bridge unseal` writes the sealed keys back in the clear, before a sealer
	// is removed, and exits.
	if len(os.Args) > 1 && os.Args[1] == "unseal" {
		os.Exit(runUnseal(log))
	}

	cfg, err := ConfigFromEnv()
	if err != nil {
		log.Error("config", "error", err)
		os.Exit(1)
	}
	// SIGTERM (a deploy, a stop) lets the store go before the process ends, so
	// the next process holds it at once.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	if cfg.ExitWithStdin {
		go exitWithStdin(os.Stdin, func() {
			log.Info("stdin closed: the parent is gone, and so is the bridge")
			stop()
		})
	}

	serve(ctx, cfg, log)
}

// serve is the bridge from its hold on the store to its stop, when ctx ends.
//
// Another process that holds a SQLite store is on this machine, most likely at the address
// this one is to answer on: nothing is listened on until it ends. One that holds a Postgres
// may be anywhere, and whoever replaces it may want to reach this one before they stop it,
// so calls are answered 503 standby meanwhile.
func serve(ctx context.Context, cfg *Config, log *slog.Logger) {
	server := NewServer(cfg, log.With("part", "http"))
	held, closed := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(closed)
		store, err := OpenStore(ctx, cfg.DatabaseURL, cfg.Sealer.Kind, newSealer(cfg.Sealer), log.With("part", "store"))
		if err != nil {
			if !errors.Is(err, context.Canceled) {
				log.Error("store", "error", err)
				os.Exit(1)
			}
			return
		}
		// A hold lost means another process may hold the store now: nothing of this one may
		// touch a session again, whether it starts, runs or stops.
		go func() {
			<-store.Lost()
			log.Error("the store's hold is lost: stopping")
			os.Exit(1)
		}()
		if sealed, err := store.SealClear(ctx); err != nil {
			log.Error("sealing the sessions found in the clear", "error", err)
			os.Exit(1)
		} else if sealed > 0 {
			log.Info("sealed the sessions found in the clear", "sessions", sealed)
		}
		manager := NewManager(cfg, store, log.With("part", "sessions"))
		if err := manager.Start(ctx); err != nil {
			log.Error("sessions", "error", err)
			os.Exit(1)
		}
		server.hold(manager)
		close(held)
		<-ctx.Done()
		// Every client closed, then the store let go: the next process opens the same
		// keys the moment it holds it.
		manager.Stop()
		store.Close()
	}()

	if isSQLite(cfg.DatabaseURL) {
		select {
		case <-held:
		case <-closed: // stopped before the store was this process's
			return
		}
	}
	if err := server.Serve(ctx); err != nil {
		log.Error("http", "error", err)
		os.Exit(1)
	}
	<-closed
}

// runUnseal is `bridge unseal`: with the same DATABASE_URL and SEALER the bridge
// runs with, and the bridge stopped, it writes every session's keys back in the
// clear. It exits 1, and keeps sealed, any session whose keys do not open.
func runUnseal(log *slog.Logger) int {
	sealer, err := sealerConfigFromEnv()
	if err != nil {
		log.Error("config", "error", err)
		return 1
	}
	if sealer.Kind == "" {
		log.Error("unseal needs the SEALER the sessions were sealed with")
		return 1
	}
	databaseURL := os.Getenv("DATABASE_URL")
	if databaseURL == "" {
		log.Error("config", "error", "DATABASE_URL is required")
		return 1
	}
	ctx := context.Background()
	store, err := OpenStore(ctx, databaseURL, sealer.Kind, newSealer(sealer), log)
	if err != nil {
		log.Error("store", "error", err)
		return 1
	}
	defer store.Close()
	opened, kept, err := store.Unseal(ctx)
	if err != nil {
		log.Error("unseal", "error", err)
		return 1
	}
	log.Info("unsealed", "sessions", opened, "kept_sealed", kept)
	if kept > 0 {
		return 1
	}
	return 0
}
