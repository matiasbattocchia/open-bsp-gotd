package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/gotd/log"
	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

// quiet is the log every bridge under test writes, at DEBUG, as the bridge itself builds
// it. Nobody reads it but heard, which holds each line of the run to what the log may say:
// a run in which one says more is a failed run (TestMain).
var quiet = newLogger(&heard, "DEBUG")

var heard = overhearing{private: map[string]bool{
	testPhone: true, "+549": true, "@bea": true, "helper_bot": true, "Bea": true, "Ruiz": true, "Carl": true, "Ana": true,
}}

// overhearing is a log that knows what no line may say.
type overhearing struct {
	sync.Mutex
	private map[string]bool
	told    []string
	lines   int
}

func (o *overhearing) Write(line []byte) (int, error) {
	o.Lock()
	defer o.Unlock()
	o.lines++
	for words := range o.private {
		if bytes.Contains(line, []byte(words)) {
			o.told = append(o.told, fmt.Sprintf("%q in %s", words, line))
		}
	}
	return len(line), nil
}

// keeps has no line of the log say words somebody wrote. Few of them are too common to
// tell from the bridge's own.
func (o *overhearing) keeps(words string) {
	if words = strings.TrimSpace(words); len(words) < 8 || !strings.Contains(words, " ") || strings.Contains(words, "\n") {
		return
	}
	o.Lock()
	defer o.Unlock()
	o.private[words] = true
}

func (o *overhearing) said() []string {
	o.Lock()
	defer o.Unlock()
	return slices.Clone(o.told)
}

// A refused dispatch is logged by its record's id, with the contract's word for why and
// Telegram's. Catches the words of a person, a bot's options and somebody's number at
// WARN, where the answer to the consumer was logged whole.
func TestARefusedDispatchIsLoggedWithoutItsWords(t *testing.T) {
	b := newBridge(t)
	var kept bytes.Buffer
	cfg := *b.cfg
	server := NewServer(&cfg, newLogger(&kept, "DEBUG"))
	server.hold(b.Manager)
	session, f := b.talking("acme")
	b.met(session)
	b.hears(session, message(b.buttons(5, inline(&tg.InlineButtonTypeCallback{Data: []byte("pay")}))))
	when(f, func(*tg.MessagesSendMessageRequest) (bin.Encoder, error) {
		return nil, tgerr.New(403, "CHAT_WRITE_FORBIDDEN")
	})
	when(f, func(*tg.ContactsResolvePhoneRequest) (bin.Encoder, error) {
		return nil, tgerr.New(400, "PHONE_NOT_OCCUPIED")
	})
	routes := server.routes()
	refused := func(body string) string {
		t.Helper()
		kept.Reset()
		req, _ := http.NewRequest("POST", "/sessions/"+testKey.String()+"/dispatch", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer t")
		var answer muxRefusal
		answer.header = http.Header{}
		routes.ServeHTTP(&answer, req)
		if answer.status < 400 {
			t.Fatalf("it answers %d", answer.status)
		}
		return kept.String()
	}
	answers := fmt.Sprintf(`{"type":"text","text":"my password is hunter2","re_message_id":%q}`, external("5003", 5))
	for body, says := range map[string][]string{
		saying("5003", answers):                       {"record=r1", "status=422", "code=invalid"},
		saying("+5491100000200", text("Call me now")): {"record=r1", "status=422", "code=refused"},
		saying(beaChat, text("Call me now")):          {"record=r1", "status=422", "code=refused", "telegram=CHAT_WRITE_FORBIDDEN"},
	} {
		line := refused(body)
		for _, words := range says {
			if !strings.Contains(line, words) {
				t.Errorf("the log does not say %s: %s", words, line)
			}
		}
		for _, words := range []string{"hunter2", "Option 1", "Call me", "5491100000200"} {
			if strings.Contains(line, words) {
				t.Errorf("the log says %q: %s", words, line)
			}
		}
	}
}

// Whatever a line is given, numbers and handles are taken out of it, and what tells one
// thing from another stays: whose session, which chat, which message, why. Catches a
// number that comes with an error nobody thought of, and gotd's own lines.
func TestALineNamesNobody(t *testing.T) {
	var line bytes.Buffer
	logger := newLogger(&line, "DEBUG")
	logger.With("session", testKey).Warn("it failed", "chat", newsChat, "message", external(beaChat, 7),
		"error", fmt.Errorf("history of %s: %w", testKey, errors.New(`"@ana_b" or +54 9 11 0000-0200: nobody`)),
		"extra", map[string]any{"of": testKey.String()}, "wait", 41)
	want := `session=777000111@acme chat=-1000000008001 message=tgd.777000111.5001.7 ` +
		`error="history of 777000111@acme: \"@…\" or +…: nobody" extra=map[of:777000111@acme] wait=41`
	if said := strings.TrimSpace(line.String()); !strings.HasSuffix(said, want) {
		t.Errorf("the line is\n%s, not\n%s", said, want)
	}

	line.Reset()
	newGotdLog(logger).Log(t.Context(), log.LevelInfo, "Got self", log.String("username", "ana_b"), log.String("title", "Team"),
		log.Any("update", me), log.String("method", "users.getUsers"), log.Int("dc_id", 2), log.Error(tgerr.New(500, "RPC_CALL_FAIL")))
	said := line.String()
	for _, words := range []string{"ana_b", "Team", "update="} {
		if strings.Contains(said, words) {
			t.Errorf("gotd's line says %q: %s", words, said)
		}
	}
	for _, words := range []string{"level=DEBUG", "method=users.getUsers", "dc_id=2", "RPC_CALL_FAIL"} {
		if !strings.Contains(said, words) {
			t.Errorf("gotd's line does not say %s: %s", words, said)
		}
	}
}

// What gotd calls an error is logged as one, but for what it left undone because its client
// was closed. Catches a failure hidden because the client was closing, or because it was
// cut by something else.
func TestOnlyWhatAClosedClientLeftIsNoError(t *testing.T) {
	closed, cancel := context.WithCancel(t.Context())
	cancel()
	left := fmt.Errorf("get difference: %w", context.Canceled)
	for name, tc := range map[string]struct {
		ctx   context.Context
		err   error
		level string
	}{
		"what a closed client left": {closed, left, "level=DEBUG"},
		"a failure as it closed":    {closed, errors.New("disk full"), "level=ERROR"},
		"what an open client left":  {t.Context(), left, "level=ERROR"},
	} {
		var line bytes.Buffer
		newGotdLog(newLogger(&line, "DEBUG")).Log(tc.ctx, log.LevelError, "Handle updates error", log.Error(tc.err))
		if !strings.Contains(line.String(), tc.level) {
			t.Errorf("%s is logged as %s", name, line.String())
		}
	}
}

// The tests' own log is held to it too. Catches a guard that hears nothing.
func TestTheRunsLogIsOverheard(t *testing.T) {
	var one overhearing
	one.private = map[string]bool{}
	one.keeps("see you at five")
	newLogger(&one, "DEBUG").Debug("a message", "text", "I will see you at five")
	if told := one.said(); len(told) != 1 || one.lines != 1 {
		t.Errorf("it hears %q in %d lines", told, one.lines)
	}
}
