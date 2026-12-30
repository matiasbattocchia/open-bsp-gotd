package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gotd/td/bin"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

// The judge, step by step, in API.md's order. Each row is a way a rule can let
// through what it should refuse, or refuse what it should let through.
func TestTheJudgeFollowsTheRuleInOrder(t *testing.T) {
	const (
		group   = "-4123456789"
		super   = "-1009876543210"
		channel = "-1001234567890"
		person  = "777000222"
	)
	all50 := `{"revision": "a", "mode": "all", "watch_only": {"broadcast": true, "min_members": 50}}`
	traffic := func(kind chatKind, members int, chat string) filterItem {
		return filterItem{kind: kind, members: members, chat: chat}
	}
	of := func(line itemLine, item filterItem) filterItem {
		item.line = line
		return item
	}
	moved := func(item filterItem) filterItem {
		item.was = group
		return item
	}
	for _, tc := range []struct {
		name string
		rule string // "" for none
		item filterItem
		want filterVerdict
	}{
		{"with no rule a large group passes", "",
			traffic(chatGroup, 600, group), admitNoRule},
		{"an upgrade passes a rule that refuses everything", `{"revision": "a", "mode": "none", "ignore": ["` + group + `"]}`,
			of(lineAlways, traffic(chatGroup, 0, group)), admitAlways},
		{"ignore beats watch", `{"revision": "a", "mode": "all", "watch": ["` + person + `"], "ignore": ["` + person + `"]}`,
			traffic(chatDirect, 0, person), refuseIgnored},
		{"ignore beats watch on a membership line", `{"revision": "a", "mode": "all", "watch": ["` + group + `"], "ignore": ["` + group + `"]}`,
			of(lineMembership, traffic(chatGroup, 3, group)), refuseIgnored},
		{"a watched chat passes mode none", `{"revision": "a", "mode": "none", "watch": [" ` + person + ` "]}`,
			traffic(chatDirect, 0, person), admitWatched},
		{"mode none refuses what it does not watch", `{"revision": "a", "mode": "none", "watch": ["` + group + `"]}`,
			traffic(chatDirect, 0, person), refuseMode},
		{"mode none refuses the account's own chat as any other", `{"revision": "a", "mode": "none"}`,
			traffic(chatDirect, 0, userAddress(testUser)), refuseMode},
		{"mode all admits an unwatched person", all50,
			traffic(chatDirect, 0, person), admitMode},
		{"a group of exactly min_members is refused", all50,
			traffic(chatGroup, 50, super), refuseWatchOnly},
		{"a group under min_members passes", all50,
			traffic(chatGroup, 49, super), admitMode},
		{"a large group watched passes", `{"revision": "a", "mode": "all", "watch": ["` + super + `"], "watch_only": {"min_members": 50}}`,
			traffic(chatGroup, 60, super), admitWatched},
		{"a join in that large group still passes", all50,
			of(lineMembership, traffic(chatGroup, 60, group)), admitMode},
		{"a join under mode none is judged by the lists", `{"revision": "a", "mode": "none"}`,
			of(lineMembership, traffic(chatGroup, 3, group)), refuseMode},
		{"a group whose size is unknown passes", all50,
			traffic(chatGroup, 0, group), admitMode},
		{"a channel is refused under broadcast unless watched", all50,
			traffic(chatChannel, 0, channel), refuseWatchOnly},
		{"a watched channel passes broadcast", `{"revision": "a", "mode": "all", "watch": ["` + channel + `"], "watch_only": {"broadcast": true}}`,
			traffic(chatChannel, 0, channel), admitWatched},
		{"a channel is no group: min_members does not size it", `{"revision": "a", "mode": "all", "watch_only": {"min_members": 50}}`,
			traffic(chatChannel, 5000, channel), admitMode},
		{"a group's new id takes the old one's watch", `{"revision": "a", "mode": "none", "watch": ["` + group + `"]}`,
			moved(traffic(chatGroup, 9, super)), admitWatched},
		{"a group's new id takes the old one's ignore", `{"revision": "a", "mode": "all", "ignore": ["` + group + `"]}`,
			moved(traffic(chatGroup, 9, super)), refuseIgnored},
		{"a rule naming the new id decides by it", `{"revision": "a", "mode": "all", "watch": ["` + super + `"], "ignore": ["` + group + `"]}`,
			moved(traffic(chatGroup, 9, super)), admitWatched},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var rule *filterRule
			if tc.rule != "" {
				rule = ruleOf(t, tc.rule)
			}
			if got := rule.admit(tc.item); got != tc.want {
				t.Errorf("admit = %s, want %s", got, tc.want)
			}
		})
	}
}

// A group's size is what its updates say, else what the session last knew, else
// one read of the group; it passes only when that read fails too.
func TestAGroupIsSizedByWhatIsKnownOfIt(t *testing.T) {
	b := newBridge(t)
	session := b.pair(testOwner)
	b.rule(session, `{"revision": "a", "mode": "all", "watch_only": {"min_members": 50}}`)
	reads, answer := 0, 0
	b.readGroupSize = func(context.Context, *Session, string) (int, error) {
		reads++
		return answer, nil
	}
	judge := func(s sighting) filterVerdict {
		t.Helper()
		s.kind = chatGroup
		verdict, err := b.admit(b.ctx, session, s)
		if err != nil {
			t.Fatal(err)
		}
		return verdict
	}
	if got := judge(sighting{chat: "-1001", at: b.now()}); got != admitMode || reads != 1 {
		t.Errorf("a size no read tells: %s after %d reads", got, reads)
	}
	answer = 60
	if got := judge(sighting{chat: "-1002", at: b.now()}); got != refuseWatchOnly || reads != 2 {
		t.Errorf("read as 60: %s after %d reads", got, reads)
	}
	if got := judge(sighting{chat: "-1003", at: b.now(), members: 80}); got != refuseWatchOnly || reads != 2 {
		t.Errorf("said to be 80: %s after %d reads", got, reads)
	}
	if got := judge(sighting{chat: "-1003", at: b.now()}); got != refuseWatchOnly || reads != 2 {
		t.Errorf("last known as 80: %s after %d reads", got, reads)
	}
}

// A rule written is kept in the store, answered as written, and its revision
// echoed on the session.
func TestARuleWrittenIsKeptAndEchoed(t *testing.T) {
	b := newBridge(t)
	b.pair(testOwner)
	path := "/sessions/" + testKey.String()
	if resp, data := b.request(http.MethodGet, path+"/filter", ""); resp.StatusCode != http.StatusOK ||
		strings.TrimSpace(string(data)) != `{"revision":null}` {
		t.Fatalf("no rule yet: %d %s", resp.StatusCode, data)
	}
	resp, data := b.request(http.MethodPut, path+"/filter", `{"revision": "9f2c41d0", "mode": "all", "watch": ["-1001234567890"],
		"ignore": ["777000222"], "watch_only": {"broadcast": true, "min_members": 50}}`)
	if resp.StatusCode != http.StatusOK || strings.TrimSpace(string(data)) != `{"revision":"9f2c41d0"}` {
		t.Fatalf("PUT: %d %s", resp.StatusCode, data)
	}
	b.restart()
	_, data = b.request(http.MethodGet, path+"/filter", "")
	var got filterRule
	if decode(t, data, &got); got.Revision != "9f2c41d0" || got.Mode != modeAll || len(got.Watch) != 1 || len(got.Ignore) != 1 ||
		!got.WatchOnly.Broadcast || got.WatchOnly.MinMembers != 50 {
		t.Errorf("GET answers %s", data)
	}
	_, data = b.request(http.MethodGet, path, "")
	var status SessionStatus
	if decode(t, data, &status); status.FilterRevision == nil || *status.FilterRevision != "9f2c41d0" {
		t.Errorf("the session echoes %s", data)
	}
}

// Two writers racing: the one that names the revision it read is refused once the
// other wrote, and nothing it sent is kept. Without if_revision the last wins.
func TestIfRevisionRefusesAStaleWriter(t *testing.T) {
	b := newBridge(t)
	b.pair(testOwner)
	path := "/sessions/" + testKey.String() + "/filter"
	for _, step := range []struct {
		body string
		code int
	}{
		{`{"revision": "b", "mode": "all", "if_revision": "a"}`, http.StatusConflict},
		{`{"revision": "a", "mode": "none"}`, http.StatusOK},
		{`{"revision": "b", "mode": "all", "if_revision": "a"}`, http.StatusOK},
		{`{"revision": "c", "mode": "none", "if_revision": "a"}`, http.StatusConflict},
	} {
		resp, data := b.request(http.MethodPut, path, step.body)
		if resp.StatusCode != step.code {
			t.Errorf("%s: %d %s, want %d", step.body, resp.StatusCode, data, step.code)
		}
		if step.code == http.StatusConflict && refusalOf(t, resp, data).Code != "revision_conflict" {
			t.Errorf("%s: %s", step.body, data)
		}
	}
	if revision, err := b.store.FilterRevision(b.ctx, testKey.String()); err != nil || *revision != "b" {
		t.Errorf("after the stale write the store keeps %v, want b", revision)
	}
}

// A rule the judge could not read is refused at the door: a misspelled mode kept
// would judge every item by accident.
func TestARuleTheJudgeCannotReadIsRefused(t *testing.T) {
	b := newBridge(t)
	b.pair(testOwner)
	for name, body := range map[string]string{
		"an unknown mode":            `{"revision": "a", "mode": "some"}`,
		"no revision":                `{"mode": "all"}`,
		"a revision past 128 bytes":  `{"revision": "` + strings.Repeat("r", 129) + `", "mode": "all"}`,
		"an empty chat":              `{"revision": "a", "mode": "none", "watch": [""]}`,
		"a negative member count":    `{"revision": "a", "mode": "all", "watch_only": {"min_members": -1}}`,
		"something that is not JSON": `mode=all`,
	} {
		resp, data := b.request(http.MethodPut, "/sessions/"+testKey.String()+"/filter", body)
		want := http.StatusUnprocessableEntity
		if name == "something that is not JSON" {
			want = http.StatusBadRequest
		}
		if resp.StatusCode != want {
			t.Errorf("%s: %d %s, want %d", name, resp.StatusCode, data, want)
		}
	}
	if revision, err := b.store.FilterRevision(b.ctx, testKey.String()); err != nil || revision != nil {
		t.Errorf("a refused rule was kept: %v, %v", revision, err)
	}
}

// A rule kept that does not read judges nothing: the item is held back, never let
// through and never dropped. Catches a corrupt rule taken for no rule at all.
func TestARuleThatDoesNotReadJudgesNothing(t *testing.T) {
	b := newBridge(t)
	session := b.pair(testOwner)
	if _, err := b.store.DB.Exec(`insert into bridge_filters (session, revision, rule, updated_at) values ($1, 'a', '{"mode":"some"}', 0)`,
		testKey.String()); err != nil {
		t.Fatal(err)
	}
	if _, err := b.admit(b.ctx, session, sighting{chat: "777000222"}); !errors.Is(err, errUnjudged) {
		t.Errorf("admit = %v, want it held back", err)
	}
	if items := b.items(session); len(items) != 0 {
		t.Errorf("said of an item it did not judge: %+v", items)
	}
}

// A rule whose write failed may be the store's all the same, its answer lost. Whichever
// answer is, a session is judged from then on by the rule the store has, and a consumer reads
// that one. Catches a bridge that goes on with the rule it remembers: it lets through what
// the consumer turned away, and refuses the same rule written again, over a revision that is
// there no more. Runs with TEST_POSTGRES_URL.
func TestARuleWrittenIsTheOneThatJudgesWhateverAnswerIsLost(t *testing.T) {
	if os.Getenv("TEST_POSTGRES_URL") == "" {
		t.Skip("TEST_POSTGRES_URL is not set")
	}
	dsn := storeToStartOn(t)
	store := openTestStore(t, dsn)
	defer store.Close()
	ctx, key, whole, landed := context.Background(), testKey.String(), store.DB, 0
	defer func() { store.DB = whole }()
	for lost := int64(1); ; lost++ {
		if err := store.SaveFilter(ctx, key, ruleOf(t, `{"revision":"before","mode":"all"}`), nil); err != nil {
			t.Fatal(err)
		}
		through, asked := losing(t, dsn, lost)
		store.DB = limited(t, through, 200*time.Millisecond)
		before := "before"
		failed := inTime(t, time.Second, "a rule written", func() error {
			return store.SaveFilter(ctx, key, ruleOf(t, `{"revision":"after","mode":"none"}`), &before)
		})
		store.DB = whole
		kept, err := store.loadFilter(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		judges, err := store.Filter(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		if judges.Revision != kept.Revision {
			t.Errorf("answer %d lost (%v): the store has the rule %q, and %q judges", lost, failed, kept.Revision, judges.Revision)
		}
		if failed != nil && kept.Revision == "after" {
			landed++
		}
		if asked.Load() < lost {
			if failed != nil || landed == 0 {
				t.Errorf("with every answer the write says %v, and %d landed with theirs lost", failed, landed)
			}
			return
		}
	}
}

// A rule written over the revision it names may be written twice, by a driver whose connection
// was cut: the second finds the revision the first one left, and the consumer hears of a
// conflict with its own rule. The store has it, so it judges, and the next is written over it.
// Catches a bridge that believes the conflict, and goes on with the rule before. Runs with
// TEST_POSTGRES_URL.
func TestARuleInConflictWithItselfIsTheOneThatJudges(t *testing.T) {
	b := newBridge(t)
	b.pair(testOwner)
	key, pooler := testKey.String(), b.pooled()
	session := b.Get(testKey)
	b.rule(session, `{"revision":"before","mode":"all"}`)
	before, after := "before", "after"
	pooler.cuts("update bridge_filters")
	said := b.store.SaveFilter(b.ctx, key, ruleOf(t, `{"revision":"after","mode":"none"}`), &before)
	if kept, err := b.store.loadFilter(b.ctx, key); err != nil || kept.Revision != after {
		t.Fatalf("the store has the rule %+v (%v), want the one whose answer was lost", kept, err)
	}
	if verdict, err := b.admit(b.ctx, session, sighting{chat: beaChat}); err != nil || verdict.admits() {
		t.Errorf("the write said %q, and an item is judged %v (%v), want the new rule to turn it away", said, verdict, err)
	}
	if err := b.store.SaveFilter(b.ctx, key, ruleOf(t, `{"revision":"next","mode":"all"}`), &after); err != nil {
		t.Errorf("the rule after it: %v", err)
	}
}

// From a write or a drop of a rule that failed until the store says which it has, nothing is
// judged, by the one remembered or by none; nor is one read before it failed remembered.
func TestAfterARuleIsNotWrittenNothingIsJudgedUntilItReads(t *testing.T) {
	for what, fails := range map[string]func(context.Context, *Store, string) error{
		"written": func(ctx context.Context, s *Store, key string) error {
			return s.SaveFilter(ctx, key, ruleOf(t, `{"revision":"after","mode":"none"}`), nil)
		},
		"dropped": func(ctx context.Context, s *Store, key string) error { return s.ForgetFilter(ctx, key) },
	} {
		t.Run(what, func(t *testing.T) {
			b := newBridge(t)
			session := b.pair(testOwner)
			key := testKey.String()
			b.rule(session, `{"revision":"before","mode":"all"}`)
			if _, err := b.store.DB.Exec(`alter table bridge_filters rename to bridge_filters_away`); err != nil {
				t.Fatal(err)
			}
			_, _, began := b.store.filters.remembered(key)
			if err := fails(b.ctx, b.store, key); err == nil {
				t.Fatalf("a rule is %s in no table", what)
			}
			if verdict, err := b.admit(b.ctx, session, sighting{chat: beaChat}); !errors.Is(err, errUnjudged) {
				t.Errorf("an item is judged %v (%v), want it held back", verdict, err)
			}
			if _, settled := b.store.filters.settle(key, ruleOf(t, `{"revision":"before","mode":"all"}`), began); settled {
				t.Error("a rule read before it failed is remembered after it")
			}
			if _, err := b.store.DB.Exec(`alter table bridge_filters_away rename to bridge_filters`); err != nil {
				t.Fatal(err)
			}
			if verdict, err := b.admit(b.ctx, session, sighting{chat: beaChat}); err != nil || !verdict.admits() {
				t.Errorf("once the rule reads, an item is judged %v (%v)", verdict, err)
			}
		})
	}
}

// While Telegram will not say yet how many are in a group, what comes of it waits, in its
// order and across a restart, and what comes of the other chats does not. It says what it
// has to once Telegram answers, or once a rule asks no size of it. Catches a session with
// one group nobody can size that says nothing of anybody.
func TestAGroupOfUnknownSizeWaitsAlone(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.rule(session, `{"revision":"r1","mode":"all","watch_only":{"min_members":500}}`)
	b.limits.now = b.now
	tells := f.answers["channels.getFullChannel"]
	busy := func(*tg.ChannelsGetFullChannelRequest) (bin.Encoder, error) {
		return nil, tgerr.New(420, "FLOOD_WAIT_300")
	}
	when(f, busy)
	says := func(id int, words string) tg.UpdateClass { return message(b.wrote(id, inForum(), bea.ID, words)) }
	b.hears(session, says(1, "first"), message(b.wrote(2, withBea(), bea.ID, "hello")), says(3, "second"))
	edited := b.wrote(1, inForum(), bea.ID, "first, amended")
	edited.SetEditDate(b.date())
	b.hears(session, &tg.UpdateEditChannelMessage{Message: edited},
		&tg.UpdateChannelUserTyping{ChannelID: forum.ID, FromID: withBea(), Action: &tg.SendMessageTypingAction{}})
	if said := b.says(session); len(said.Messages) != 1 || said.Messages[0].ExternalID != external(beaChat, 2) || len(said.Edits)+len(said.Typing) != 0 {
		t.Errorf("while a group waits, the session says %s", jsonOf(t, said))
	}

	b.restart()
	session = b.Get(testKey)
	b.limits.now = b.now
	f = b.answering(session)
	when(f, busy)
	b.hears(session, says(4, "third"))
	if said := b.says(session); len(said.Messages) != 0 || f.count("channels.getFullChannel") != 0 {
		t.Errorf("after a restart, it says %s, asked %d times", jsonOf(t, said), f.count("channels.getFullChannel"))
	}
	ctx, cancel := context.WithCancel(b.ctx)
	done := make(chan struct{})
	go func() { defer close(done); b.takeHeldIn(ctx, session) }()
	defer func() { cancel(); <-done }()
	eventually(t, "it is asked again", func() bool { return b.limits.flooded(session.Address, familyChats) > 0 })
	f.mu.Lock()
	f.answers["channels.getFullChannel"] = tells
	f.mu.Unlock()
	b.pass(301 * time.Second)
	b.hears(session, says(5, "fourth"))
	session.judges()
	var said WebhookBatch
	eventually(t, "it says what waited", func() bool {
		more := b.says(session)
		said.Messages, said.Edits = append(said.Messages, more.Messages...), append(said.Edits, more.Edits...)
		return len(said.Messages) == 4
	})
	for i, id := range []int{1, 3, 4, 5} {
		if said.Messages[i].ExternalID != external(forumChat, id) {
			t.Errorf("the %dth thing it says is %s", i, said.Messages[i].ExternalID)
		}
	}
	if len(said.Edits) != 1 || f.count("channels.getFullChannel") > 3 { // refused, then for its size and for its line
		t.Errorf("it says %d edits, asked %d times", len(said.Edits), f.count("channels.getFullChannel"))
	}
	eventually(t, "nothing is held", func() bool {
		session.taking.Lock()
		defer session.taking.Unlock()
		return len(session.held) == 0
	})
	b.hears(session, says(6, "fifth"))
	if said := b.says(session); len(said.Messages) != 1 {
		t.Errorf("judged, it says %s", jsonOf(t, said))
	}

	b.rule(session, `{"revision":"r2","mode":"all","watch_only":{"min_members":500}}`)
	when(f, func(*tg.MessagesGetFullChatRequest) (bin.Encoder, error) {
		return nil, tgerr.New(500, "INTERNAL")
	})
	unsized := *team
	unsized.ParticipantsCount = 0
	b.names(session, []tg.UserClass{bea}, []tg.ChatClass{&unsized}, message(b.wrote(7, inTeam(), bea.ID, "hi")))
	if said := b.says(session); len(said.Messages) != 0 {
		t.Errorf("another group of unknown size says %s", jsonOf(t, said))
	}
	if resp, body := b.request("PUT", "/sessions/"+testKey.String()+"/filter", `{"revision":"r3","mode":"all"}`); resp.StatusCode != 200 {
		t.Fatalf("the rule answers %d %s", resp.StatusCode, body)
	}
	eventually(t, "a rule that asks no size lets it speak", func() bool { return len(b.says(session).Messages) == 1 })
}

// A group whose size its rule asks for is read once, and one Telegram is too busy to
// tell of is not judged until it tells: nothing of it passes meanwhile. One Telegram
// will not tell of passes, and is not asked about at every message. Catches a refused
// group let in by the flood its own reads made.
func TestAGroupsSizeIsReadOnce(t *testing.T) {
	b := newBridge(t)
	session, f := b.talking("acme")
	b.rule(session, `{"revision":"r1","mode":"all","watch_only":{"min_members":50}}`)
	b.limits.now = b.now
	tells := f.answers["channels.getFullChannel"]
	when(f, func(*tg.ChannelsGetFullChannelRequest) (bin.Encoder, error) {
		return nil, tgerr.New(420, "FLOOD_WAIT_300")
	})
	for i := 1; i <= 5; i++ {
		b.hears(session, message(b.wrote(i, inForum(), bea.ID, "secret")))
	}
	if n := f.count("channels.getFullChannel"); n != 1 {
		t.Errorf("it is asked for %d times", n)
	}
	if err := b.takeAllHeld(b.ctx, session); err == nil {
		t.Error("it is judged with no size")
	}
	if said := b.items(session); len(said) != 0 {
		t.Errorf("a group nobody judged says %s", jsonOf(t, said))
	}
	f.answers["channels.getFullChannel"] = tells
	b.pass(301 * time.Second)
	if err := b.takeAllHeld(b.ctx, session); err != nil {
		t.Error(err)
	}
	b.restart()
	session = b.Get(testKey)
	f = b.answering(session)
	b.hears(session, message(b.wrote(6, inForum(), bea.ID, "secret")))
	if said := b.says(session); len(said.Messages) != 0 || f.count("channels.getFullChannel") != 0 {
		t.Errorf("a group of 300 says %s, its size read again %d times", jsonOf(t, said), f.count("channels.getFullChannel"))
	}

	when(f, func(*tg.MessagesGetFullChatRequest) (bin.Encoder, error) {
		return nil, tgerr.New(400, "CHAT_ID_INVALID")
	})
	unsized := *team
	unsized.ParticipantsCount = 0
	for i := 7; i <= 9; i++ {
		if err := b.intake(b.ctx, session, &tg.Updates{
			Updates: []tg.UpdateClass{message(b.wrote(i, inTeam(), bea.ID, "hi"))}, Users: []tg.UserClass{bea}, Chats: []tg.ChatClass{&unsized},
		}); err != nil {
			t.Fatal(err)
		}
	}
	if said := b.says(session); len(said.Messages) != 3 {
		t.Errorf("a group Telegram will not size says %s", jsonOf(t, said))
	}
	if n := f.count("messages.getFullChat"); n > 2 { // for its size, and for its line
		t.Errorf("it is asked about %d times", n)
	}
}
