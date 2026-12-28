package main

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/clock"
	"github.com/gotd/td/session"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/dcs"
	"github.com/gotd/td/tg"
)

// READ_TIMEOUT is how long Telegram may leave a read unanswered before its
// connection is taken for dead: gotd makes another and asks once more. A call that
// changes something is not asked twice behind its caller's back (crossing).
const READ_TIMEOUT = time.Minute

// crossing is one call that changes something, on its way to Telegram (changing).
//
// gotd makes a call again by itself when its line drops before Telegram acknowledged it,
// on the line that follows. Telegram may have taken it all the same, and only what it
// knows by an id of the call's own, a message's random_id, is then one call: a button
// would be pressed twice, a group made twice. So a call with no such id goes over the line
// it left on and no other. On that one gotd may well send it again: Telegram knows it
// there by its number, or refused the first.
type crossing struct {
	lines *atomic.Int64 // which line the client is on, nil for a call no client took yet
	line  atomic.Int64  // the one it left on, 0 before it did
}

// errOtherLine is a call kept from being made again on another line.
var errOtherLine = errors.New("the line dropped before Telegram said it had it")

type crossingKey struct{}

// stayed answers whether the call is known not to have left.
func (c *crossing) stayed() bool { return c.lines != nil && c.line.Load() == 0 }

func (c *crossing) left() bool { return c.line.Load() != 0 }

// overOneLine keeps a client's calls that change something to one line each. lines moves
// at every line the client opens or loses.
func overOneLine(lines *atomic.Int64) telegram.Middleware {
	return telegram.MiddlewareFunc(func(next tg.Invoker) telegram.InvokeFunc {
		return func(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
			call, named := input.(bin.Object)
			way, changes := ctx.Value(crossingKey{}).(*crossing)
			if named && changes {
				way.lines = lines
				input = crossingCall{Object: call, way: way}
			}
			return next.Invoke(ctx, input, output)
		}
	})
}

// crossingCall is a call as gotd writes it on a line: once, and again when it sends it
// again.
type crossingCall struct {
	bin.Object
	way *crossing
}

func (c crossingCall) Encode(b *bin.Buffer) error {
	line := c.way.lines.Load()
	if !c.way.line.CompareAndSwap(0, line) && c.way.line.Load() != line {
		switch c.Object.(type) {
		case interface{ GetRandomID() int64 }, interface{ GetRandomID() []int64 }:
		default:
			return errOtherLine
		}
	}
	return c.Object.Encode(b)
}

// telegramServers is how every client of this process finds Telegram's servers: nil, by
// gotd's own list of them. A variable for the tests, whose default is to find none.
var telegramServers dcs.Resolver

// newClient builds a Telegram client on a session's keys. It runs under the
// operator's application, and the account's list of sessions shows it as
// DEVICE_NAME. tune sets what its caller needs of it.
func (m *Manager) newClient(keys session.Storage, tune func(*telegram.Options)) *telegram.Client {
	opts := telegram.Options{
		Clock:          m.machine,
		SessionStorage: keys,
		Logger:         newGotdLog(m.log.With("part", "gotd")),
		Device: telegram.DeviceConfig{
			DeviceModel:    m.cfg.DeviceName,
			SystemVersion:  "open-bsp-gotd",
			AppVersion:     bridgeVersion,
			SystemLangCode: "en",
			LangCode:       "en",
		},
		RequestTimeout: readTimeout,
		Resolver:       telegramServers,
	}
	if m.cfg.TestDC != 0 {
		opts.DC, opts.DCList = m.cfg.TestDC, dcs.Test()
	}
	tune(&opts)
	if m.servers != nil {
		m.servers(&opts)
	}
	return telegram.NewClient(m.cfg.AppID, m.cfg.AppHash, opts)
}

// telegramClock tells Telegram's time, as a client learnt it: Telegram says in its own when
// a login code lapses, and the machine's clock may be minutes away from it.
type telegramClock struct {
	clock.Clock // the machine's
	client      *telegram.Client
}

func (c telegramClock) Now() time.Time { return c.Clock.Now().Add(c.client.ServerTimeOffset()) }

// here is a time of Telegram's by the machine's clock.
func (c telegramClock) here(at time.Time) time.Time { return at.Add(-c.client.ServerTimeOffset()) }

// readTimeout is READ_TIMEOUT for a call that only reads, none for any other: gotd makes
// one again by itself once it passes. A button's press reads its bot's answer, and is a
// press for all its name.
func readTimeout(input bin.Encoder) time.Duration {
	method := telegram.MethodName(input)
	_, name, _ := strings.Cut(method, ".")
	if _, press := input.(*tg.MessagesGetBotCallbackAnswerRequest); press {
		return 0
	}
	if strings.HasPrefix(name, "get") && !strings.HasPrefix(method, "upload.") {
		return READ_TIMEOUT
	}
	return 0
}

// ownName is the account's own name, "" while the session has not read it.
func (s *Session) ownName() string {
	if self := s.self.Load(); self != nil {
		return personName(self)
	}
	return ""
}

// phone is the account's number in digits, "" while the session has not read it, or when
// Telegram names none.
func (s *Session) phone() string {
	if self := s.self.Load(); self != nil {
		return digits(self.Phone)
	}
	return ""
}

// learnSelf keeps what Telegram says of the account itself, and answers whether it is the
// session's: an import may have brought another's keys.
func (s *Session) learnSelf(self *tg.User) bool {
	if userAddress(self.ID) != s.Address {
		return false
	}
	hushed.drop(s.Address)
	s.self.Store(self)
	return true
}
