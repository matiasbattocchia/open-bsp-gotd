// open-bsp-gotd: a self-hosted Telegram bridge, the Telegram twin of
// open-bsp-whatsmeow. It holds Telegram accounts through gotd
// (github.com/gotd/td) and serves them to its consumers over bridge contract
// 2.1 (API.md); what each Telegram update becomes is CONTRACT.md.
package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"
)

func main() {
	log := newLogger(os.Getenv("LOG_LEVEL"))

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

	server := NewServer(cfg, log.With("part", "http"))
	go func() {
		store, err := OpenStore(ctx, cfg.DatabaseURL, log.With("part", "store"))
		if err != nil {
			if !errors.Is(err, context.Canceled) {
				log.Error("store", "error", err)
				os.Exit(1)
			}
			return
		}
		server.hold(store)
		go func() {
			<-ctx.Done()
			store.Close()
		}()
		// A hold lost while running means another process may hold the store
		// now: nothing of this one may touch a session again.
		select {
		case <-store.Lost():
			log.Error("the store's hold is lost: stopping")
			os.Exit(1)
		case <-ctx.Done():
		}
	}()

	if err := server.Serve(ctx); err != nil {
		log.Error("http", "error", err)
		os.Exit(1)
	}
}

// newLogger logs text lines to stderr at LOG_LEVEL: DEBUG, INFO (the default),
// WARN or ERROR.
func newLogger(level string) *slog.Logger {
	var l slog.Level
	if err := l.UnmarshalText([]byte(strings.ToUpper(level))); err != nil || level == "" {
		l = slog.LevelInfo
	}
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: l}))
}
