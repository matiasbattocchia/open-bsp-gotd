package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"regexp"
	"strings"
	"sync"

	"github.com/gotd/log"
	"github.com/gotd/log/logslog"
)

// The log is for whoever runs the bridge, who is none of the people it carries. A line
// says what happened, to which session, chat or message by its id, and why: never what
// somebody wrote, a button's words, a chat's title, a name, a phone number or an @handle,
// at any level.
//
// Whoever writes a line leaves the words out. Numbers and handles come with what a call
// asked for and with an error about it, so they are taken out of every line as it is
// written (discreet).

// newLogger logs text lines to w at a level: DEBUG, INFO (the default), WARN or ERROR.
func newLogger(w io.Writer, level string) *slog.Logger {
	var l slog.Level
	if err := l.UnmarshalText([]byte(strings.ToUpper(level))); err != nil || level == "" {
		l = slog.LevelInfo
	}
	return slog.New(slog.NewTextHandler(w, &slog.HandlerOptions{Level: l, ReplaceAttr: discreet}))
}

// discreet takes the numbers and the handles out of an attribute.
func discreet(_ []string, a slog.Attr) slog.Attr {
	switch a.Value.Kind() {
	case slog.KindString:
		a.Value = slog.StringValue(masked(a.Value.String()))
	case slog.KindAny:
		if value := a.Value.Any(); value != nil {
			a.Value = slog.StringValue(masked(fmt.Sprint(value)))
		}
	}
	return a
}

// What names somebody in a text: a number as people write it, and an @handle.
var (
	phoneNumber = regexp.MustCompile(`\+\d[\d ().-]{4,}\d`)
	handle      = regexp.MustCompile(`(^|[^\w@])@[A-Za-z]\w+`)
)

func masked(text string) string {
	text = phoneNumber.ReplaceAllString(text, "+…")
	return hushed.outOf(handle.ReplaceAllString(text, "$1@…"))
}

// hushed are the accounts' addresses that only an import's caller gave, one of which may
// be somebody's number: they are taken out of every line too, until Telegram says that
// such an account is the session's (learnSelf).
var hushed addresses

type addresses struct {
	mu  sync.RWMutex
	set map[string]bool
}

func (a *addresses) add(more ...string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.set == nil {
		a.set = make(map[string]bool)
	}
	for _, address := range more {
		a.set[address] = true
	}
}

func (a *addresses) drop(address string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	delete(a.set, address)
}

func (a *addresses) outOf(text string) string {
	a.mu.RLock()
	defer a.mu.RUnlock()
	for address := range a.set {
		text = strings.ReplaceAll(text, address, "…")
	}
	return text
}

// gotdLog is gotd's log in the bridge's. What gotd calls information is the bridge's
// debugging; and it logs what it was handed: a whole update beside a warning, a chat's
// title, the account's own handle. What it says in words is kept only where the words are
// its own (gotdSays), and an object never.
type gotdLog struct {
	next log.Logger
}

func newGotdLog(l *slog.Logger) log.Logger {
	return gotdLog{next: logslog.New(l)}
}

func (g gotdLog) level(level log.Level) log.Level {
	if level == log.LevelInfo {
		return log.LevelDebug
	}
	return level
}

func (g gotdLog) Enabled(ctx context.Context, level log.Level) bool {
	return g.next.Enabled(ctx, g.level(level))
}

// gotdSays are the attributes whose words are gotd's, or a kind of thing Telegram names.
var gotdSays = map[string]bool{
	"action": true, "addr": true, "address": true, "diff": true, "err_msg": true, "error_type": true, "gap": true,
	"gaps": true, "key_id": true, "kind": true, "method": true, "operation": true, "reason": true, "result": true,
	"state": true, "type": true, "type_id": true, "type_name": true, "update_type": true, "v": true,
}

func (g gotdLog) Log(ctx context.Context, level log.Level, msg string, attrs ...log.Attr) {
	level = g.level(level)
	kept := make([]log.Attr, 0, len(attrs))
	for _, attr := range attrs {
		switch attr.Value.Kind() {
		case log.KindAny, log.KindGroup:
		case log.KindString:
			if gotdSays[attr.Key] {
				kept = append(kept, attr)
			}
		case log.KindError:
			// A client that is closed leaves what it was doing. Nothing failed, and gotd
			// may call it an error.
			if ctx.Err() != nil && errors.Is(attr.Value.Error(), context.Canceled) {
				level = log.LevelDebug
			}
			kept = append(kept, attr)
		default:
			kept = append(kept, attr)
		}
	}
	g.next.Log(ctx, level, msg, kept...)
}
