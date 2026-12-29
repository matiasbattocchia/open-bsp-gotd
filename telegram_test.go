package main

import (
	"context"
	"encoding/hex"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/proto"
	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/dcs"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"github.com/gotd/td/tgtest"
	"github.com/gotd/td/tgtest/cluster"
	"github.com/gotd/td/transport"
)

// fakeTelegram answers the calls a test tells it to: over the wire, as gotd's own
// test server (servers), or without one, as the calls themselves (Invoke). A call
// nobody told it about is refused, and named.
type fakeTelegram struct {
	t *testing.T

	mu      sync.Mutex
	answers map[string]func(req bin.Object, key string) (bin.Encoder, error)
	calls   []string
	asked   []bin.Object

	// Over the wire. elsewhere are the calls each data center but the account's own was
	// asked.
	server    *tgtest.Server
	cluster   *cluster.Cluster
	live      map[string]tgtest.Session // the newest connection of each key
	signedIn  map[string]bool           // by auth key id
	twiceUsed map[string]bool           // the keys two clients used at once
	taken     map[[2]int64]bool         // by the client's session and the message's id
	elsewhere int
	first     func(call bin.Object) (bin.Encoder, error) // what those answer, nil for nothing (livesAt)
	account   tg.User                                    // answered with who
	state     tg.UpdatesState
	// A data center in this one's place that knows none of its keys, and whether it is
	// the one that answers who dials (losesKeys).
	forgetful *fakeTelegram
	lostKeys  atomic.Bool
}

// lineDrops is an answer that never comes: Telegram took the call, says so, and the line
// drops before the answer.
type lineDrops struct{ bin.Encoder }

// lineCut is one that never comes either, and Telegram did not get to say that it took
// the call.
type lineCut struct{ bin.Encoder }

// unanswered is one that never comes on a line that stays: Telegram took the call, says
// so, and nothing more.
type unanswered struct{ bin.Encoder }

var telegramTypes = tg.TypesConstructorMap()

func typeOf(req any) string {
	if named, ok := req.(interface{ TypeName() string }); ok {
		return named.TypeName()
	}
	return fmt.Sprintf("%T", req)
}

// newFakeTelegram knows the test's account, and that nothing happened to it.
func newFakeTelegram(t *testing.T) *fakeTelegram {
	f := &fakeTelegram{
		t: t, answers: map[string]func(bin.Object, string) (bin.Encoder, error){},
		live: map[string]tgtest.Session{}, signedIn: map[string]bool{}, twiceUsed: map[string]bool{}, taken: map[[2]int64]bool{},
		account: tg.User{Self: true, ID: testUser, AccessHash: 1, FirstName: "Ana", LastName: "Test", Phone: testPhone},
		state:   tg.UpdatesState{Pts: 10, Qts: 0, Date: int(time.Now().Unix()), Seq: 1},
	}
	when(f, func(*tg.UsersGetUsersRequest) (bin.Encoder, error) {
		return &tg.UserClassVector{Elems: []tg.UserClass{f.who()}}, nil
	})
	when(f, func(*tg.UpdatesGetStateRequest) (bin.Encoder, error) { state := f.state; return &state, nil })
	when(f, func(*tg.UpdatesGetDifferenceRequest) (bin.Encoder, error) {
		return &tg.UpdatesDifferenceEmpty{Date: f.state.Date, Seq: f.state.Seq}, nil
	})
	when(f, func(*tg.HelpGetAppConfigRequest) (bin.Encoder, error) {
		return &tg.HelpAppConfig{Config: &tg.JSONObject{}}, nil
	})
	return f
}

// who is the account, a copy for each answer: encoding one writes its flags in it, and two
// clients may be answered at once.
func (f *fakeTelegram) who() *tg.User {
	account := f.account
	return &account
}

// when sets what a call of T's kind is answered.
func when[T bin.Object](f *fakeTelegram, answer func(T) (bin.Encoder, error)) {
	whenBy(f, func(req T, _ string) (bin.Encoder, error) { return answer(req) })
}

// whenBy is when, told whose auth key the call came with.
func whenBy[T bin.Object](f *fakeTelegram, answer func(req T, key string) (bin.Encoder, error)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var zero T
	f.answers[typeOf(zero)] = func(req bin.Object, key string) (bin.Encoder, error) { return answer(req.(T), key) }
}

func (f *fakeTelegram) answer(req bin.Object, key string) (bin.Encoder, error) {
	name := typeOf(req)
	f.mu.Lock()
	f.calls = append(f.calls, name)
	f.asked = append(f.asked, req)
	answer := f.answers[name]
	f.mu.Unlock()
	if answer == nil {
		return nil, tgerr.New(400, "NOT_FAKED")
	}
	return answer(req, key)
}

// count is how many calls of a kind were made.
func (f *fakeTelegram) count(name string) (n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, call := range f.calls {
		if call == name {
			n++
		}
	}
	return n
}

// last is the last call of T's kind, the zero T when there was none.
func last[T bin.Object](f *fakeTelegram) (found T) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, req := range slices.Backward(f.asked) {
		if req, ok := req.(T); ok {
			return req
		}
	}
	return found
}

// Invoke makes the fake a client's transport.
func (f *fakeTelegram) Invoke(ctx context.Context, input bin.Encoder, output bin.Decoder) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	type said struct {
		answer bin.Encoder
		err    error
	}
	came := make(chan said, 1)
	go func() {
		answer, err := f.answer(input.(bin.Object), "")
		came <- said{answer, err}
	}()
	var answer bin.Encoder
	select {
	case <-ctx.Done():
		return ctx.Err()
	case one := <-came:
		if one.err != nil {
			return one.err
		}
		answer = one.answer
	}
	var b bin.Buffer
	if err := answer.Encode(&b); err != nil {
		f.t.Errorf("the fake's answer to %s does not encode: %v", typeOf(input), err)
		return err
	}
	return output.Decode(&b)
}

// serve puts the fake on the wire, as data center 2, until the test ends. More are data
// centers beside it, where the account is signed in with no key.
//
// It holds a client to what Telegram does. A key two clients use at once is the account's
// no more: both hear AUTH_KEY_DUPLICATED. A call sent again, nothing being heard of it, has
// the message id it had, and is taken once.
func (f *fakeTelegram) serve(more ...int) {
	f.t.Helper()
	f.cluster = cluster.NewCluster(cluster.Options{Protocol: transport.Intermediate})
	f.server, _ = f.cluster.DC(2, "2")
	for _, dc := range more {
		f.cluster.DC(dc, strconv.Itoa(dc))
	}
	f.cluster.Common().Fallback(tgtest.HandlerFunc(func(server *tgtest.Server, req *tgtest.Request) error {
		id, err := req.Buf.PeekID()
		if err != nil {
			return err
		}
		build, known := telegramTypes[id]
		if !known {
			return tgerr.New(400, "NOT_KNOWN")
		}
		call := build()
		if err := call.Decode(req.Buf); err != nil {
			return err
		}
		if f.again(req) {
			return server.SendAck(context.Background(), req.Session, req.MsgID)
		}
		if server != f.server {
			f.mu.Lock()
			f.elsewhere++
			f.mu.Unlock()
			if f.first == nil {
				return tgerr.New(401, "AUTH_KEY_UNREGISTERED")
			}
			answer, err := f.first(call)
			if err != nil {
				return err
			}
			return server.SendResult(req, answer)
		}
		key := hex.EncodeToString(req.Session.AuthKey.ID[:])
		if f.twice(key, req.Session) {
			return tgerr.New(406, "AUTH_KEY_DUPLICATED")
		}
		f.mu.Lock()
		f.live[key] = req.Session
		in := f.signedIn[key]
		f.mu.Unlock()
		if !in {
			switch call.(type) {
			case *tg.AuthSendCodeRequest, *tg.AuthResendCodeRequest, *tg.AuthSignInRequest, *tg.AuthCheckPasswordRequest,
				*tg.AccountGetPasswordRequest, *tg.AuthExportLoginTokenRequest, *tg.AuthImportLoginTokenRequest,
				*tg.HelpGetAppConfigRequest:
			default:
				return tgerr.New(401, "AUTH_KEY_UNREGISTERED")
			}
		}
		answer, err := f.answer(call, key)
		if err != nil {
			return err
		}
		switch answer.(type) {
		case lineDrops:
			_ = server.SendAck(context.Background(), req.Session, req.MsgID)
			time.Sleep(50 * time.Millisecond) // the acknowledgement goes first
			server.ForceDisconnect(req.Session)
			return nil
		case lineCut:
			server.ForceDisconnect(req.Session)
			return nil
		case unanswered:
			return server.SendAck(context.Background(), req.Session, req.MsgID)
		}
		return server.SendResult(req, answer)
	}))
	ctx, cancel := context.WithCancel(context.Background())
	down := make(chan struct{})
	go func() {
		defer close(down)
		_ = f.cluster.Up(ctx)
	}()
	<-f.cluster.Ready()
	f.t.Cleanup(func() {
		cancel()
		<-down
	})
}

// livesAt puts the account at another of the data centers served. The one its clients dial
// first shows codes for it, each for a second, and sends whoever asks for one there once
// one was scanned, as the answer tells it.
func (f *fakeTelegram) livesAt(dc int) (scanned func()) {
	var done atomic.Bool
	f.server, _ = f.cluster.DC(dc, "")
	f.first = func(call bin.Object) (bin.Encoder, error) {
		if _, asks := call.(*tg.AuthExportLoginTokenRequest); !asks {
			return nil, tgerr.New(401, "AUTH_KEY_UNREGISTERED")
		}
		if done.Load() {
			return &tg.AuthLoginTokenMigrateTo{DCID: dc, Token: []byte("moved")}, nil
		}
		return &tg.AuthLoginToken{Token: []byte("token"), Expires: int(time.Now().Add(time.Second).Unix())}, nil
	}
	return func() { done.Store(true) }
}

// again answers whether a call was taken before, by its message id.
func (f *fakeTelegram) again(req *tgtest.Request) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	this := [2]int64{req.Session.ID, req.MsgID}
	was := f.taken[this]
	f.taken[this] = true
	return was
}

// twice answers whether another client is using key beside session's: the connection it
// was last seen on is another's, and does not close. A busy machine takes its time over that.
func (f *fakeTelegram) twice(key string, session tgtest.Session) bool {
	f.mu.Lock()
	was, seen := f.live[key]
	revoked := f.twiceUsed[key]
	f.mu.Unlock()
	if revoked {
		return true
	}
	if !seen || was.ID == session.ID {
		return false
	}
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if f.server.SendAck(context.Background(), was) != nil {
			return false // the same client, which dialled again
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.twiceUsed[key] = true
	return true
}

// losesKeys gives the fake a data center in its place that knows no key, as when
// Telegram's loses track of them. It answers whoever dials while lostKeys is set.
func (f *fakeTelegram) losesKeys() {
	f.forgetful = newFakeTelegram(f.t)
	f.forgetful.serve()
}

// dial points a client's options at the fake.
func (f *fakeTelegram) dial(opts *telegram.Options) {
	opts.DC, opts.DCList = 2, f.cluster.List()
	opts.PublicKeys = f.cluster.Keys()
	opts.Resolver = f.cluster.Resolver()
	opts.RetryInterval = 100 * time.Millisecond
	if f.forgetful != nil {
		opts.PublicKeys = append(slices.Clone(opts.PublicKeys), f.forgetful.cluster.Keys()...)
		opts.Resolver = atEither{Resolver: opts.Resolver, f: f}
	}
}

// atEither dials the fake, or the forgetful data center in its place.
type atEither struct {
	dcs.Resolver
	f *fakeTelegram
}

func (r atEither) Primary(ctx context.Context, dc int, list dcs.List) (transport.Conn, error) {
	if r.f.lostKeys.Load() {
		return r.f.forgetful.cluster.Resolver().Primary(ctx, dc, r.f.forgetful.cluster.List())
	}
	return r.Resolver.Primary(ctx, dc, list)
}

// admit makes an auth key the account's.
func (f *fakeTelegram) admit(key string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.signedIn[key] = true
}

// knows answers whether an auth key is the account's.
func (f *fakeTelegram) knows(key string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.signedIn[key]
}

// end makes Telegram know an auth key no more.
func (f *fakeTelegram) end(key string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.signedIn, key)
}

// push sends the account updates, naming everybody, on the newest connection of a
// key.
func (f *fakeTelegram) push(key string, updates ...tg.UpdateClass) {
	f.t.Helper()
	f.mu.Lock()
	session := f.live[key]
	f.mu.Unlock()
	users, chats := everybody()
	said := &tg.Updates{Updates: updates, Users: users, Chats: chats, Date: int(time.Now().Unix())}
	if err := f.server.Send(context.Background(), session, proto.MessageFromServer, said); err != nil {
		f.t.Fatal(err)
	}
}

// drop closes a key's connection.
func (f *fakeTelegram) drop(key string) {
	f.mu.Lock()
	session := f.live[key]
	f.mu.Unlock()
	f.server.ForceDisconnect(session)
}

// takesCode makes the fake sign in whoever brings code, asking then for a password
// when there is one: any password but "wrong" is it.
func (f *fakeTelegram) takesCode(code string, password bool) {
	when(f, func(req *tg.AuthSendCodeRequest) (bin.Encoder, error) {
		return &tg.AuthSentCode{
			Type: &tg.AuthSentCodeTypeApp{Length: len(code)}, PhoneCodeHash: "hash",
			NextType: &tg.AuthCodeTypeSMS{}, Timeout: 60,
		}, nil
	})
	whenBy(f, func(req *tg.AuthSignInRequest, key string) (bin.Encoder, error) {
		switch {
		case req.PhoneCode != code:
			return nil, tgerr.New(400, "PHONE_CODE_INVALID")
		case password:
			return nil, tgerr.New(401, "SESSION_PASSWORD_NEEDED")
		}
		f.admit(key)
		return &tg.AuthAuthorization{User: f.who()}, nil
	})
	f.takesPassword()
}

func (f *fakeTelegram) takesPassword() {
	asked := 0
	when(f, func(*tg.AccountGetPasswordRequest) (bin.Encoder, error) { return srpPassword(f.t), nil })
	whenBy(f, func(req *tg.AuthCheckPasswordRequest, key string) (bin.Encoder, error) {
		if asked++; asked == 1 { // the proof says nothing a fake can check: the first is always refused
			return nil, tgerr.New(400, "PASSWORD_HASH_INVALID")
		}
		f.admit(key)
		return &tg.AuthAuthorization{User: f.who()}, nil
	})
}

// srpPassword is an account's password as Telegram describes it, hint and all.
func srpPassword(t *testing.T) *tg.AccountPassword {
	unhex := func(s string) []byte {
		b, err := hex.DecodeString(s)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	algo := &tg.PasswordKdfAlgoSHA256SHA256PBKDF2HMACSHA512iter100000SHA256ModPow{
		Salt1: unhex("0102030405060708"), Salt2: unhex("0102030405060708090a0b0c0d0e0f10"), G: 3,
		// Telegram's own prime, the one every client knows.
		P: unhex("C71CAEB9C6B1C9048E6C522F70F13F73980D40238E3E21C14934D037563D930F" +
			"48198A0AA7C14058229493D22530F4DBFA336F6E0AC925139543AED44CCE7C37" +
			"20FD51F69458705AC68CD4FE6B6B13ABDC9746512969328454F18FAF8C595F64" +
			"2477FE96BB2A941D5BCD1D4AC8CC49880708FA9B378E3C4F3A9060BEE67CF9A4" +
			"A4A695811051907E162753B56B0F6B410DBA74D8A84B2A14B3144E0EF1284754" +
			"FD17ED950D5965B4B9DD46582DB1178D169C6BC465B0D6FF9CA3928FEF5B9AE4" +
			"E418FC15E83EBEA0F87FA9FF5EED70050DED2849F47BF959D956850CE929851F" +
			"0D8115F635B105EE2E4E15D04B2454BF6F4FADF034B10403119CD8E3B92FCC5B"),
	}
	password := &tg.AccountPassword{
		HasPassword: true, Hint: "the usual", NewAlgo: algo, NewSecureAlgo: &tg.SecurePasswordKdfAlgoUnknown{}, SRPID: 1,
	}
	password.SetCurrentAlgo(algo)
	password.SetSRPB(unhex("22" + fmt.Sprintf("%0510d", 1)))
	return password
}
