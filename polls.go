package main

import (
	"context"
	"encoding/hex"
	"errors"
	"slices"
	"strings"

	"github.com/gotd/td/tg"
)

// Telegram says a poll's votes as counts, each time all of them. A poll whose voters
// are public names them on being asked, so its bridge remembers who picked what and says
// the difference, a vote for each voter whose choice moved, as open-bsp-whatsmeow does.
// The account's own choice comes with the counts of any poll, and is a vote as well.
//
// The rest are counts and nobody's: they go under a kind of their own (`poll_tally`),
// since a vote with nothing selected is a vote withdrawn.

// VOTE_PAGES and VOTE_PAGE bound the read of a poll's voters.
const (
	VOTE_PAGES = 5
	VOTE_PAGE  = 100
)

// picks are who picked what on a poll, by address and by optionKey, and when each did,
// as far as Telegram says.
type picks struct {
	by reactionSet
	at map[string]int
}

func (p picks) add(who string, option []byte, at int) {
	if key := optionKey(option); !slices.Contains(p.by[who], key) {
		p.by[who] = append(p.by[who], key)
	}
	p.at[who] = max(p.at[who], at)
}

// optionKey is an option's bytes, which need be no text, as the store keeps them.
func optionKey(option []byte) string { return hex.EncodeToString(option) }

// tally is a poll's count as it now stands: whose vote moved, or else the count alone.
func (r *run) tally(ctx context.Context, update *tg.UpdateMessagePoll) error {
	at := messageKey{peerAddress(update.Peer), update.MsgID}
	if at.chat == "" || at.id == 0 {
		found, ok, err := r.holding(ctx, pollMedium(update.PollID))
		if err != nil {
			return err
		}
		if !ok {
			return r.drop(update, "a poll of a message the bridge does not remember")
		}
		at = found
	}
	now := r.m.now()
	if ok, err := r.admits(ctx, lineTraffic, at.chat, now, 0); !ok || err != nil {
		return err
	}
	poll, asked := update.GetPoll()
	results := update.Results
	if !asked || results.Min { // the words, or the account's own answer, are left out: the message has them
		msg, err := r.messageAt(ctx, at)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			r.m.log.Warn("a poll is not read whole", "session", r.session.key(), "chat", at.chat, "error", err)
		} else if msg, ok := msg.(*tg.Message); ok {
			if media, ok := msg.Media.(*tg.MessageMediaPoll); ok {
				poll, results, asked = media.Poll, media.Results, true
			}
		}
	}
	if !asked {
		return r.drop(update, "a tally of a poll that cannot be read")
	}
	if len(results.Results) == 0 {
		return r.drop(update, "nobody's count is shown")
	}
	f, err := r.factsOf(ctx, at.chat, now)
	if err != nil {
		return err
	}
	was, err := r.votesOn(ctx, at)
	if err != nil {
		return err
	}
	said, err := r.voters(ctx, at, poll, results, was)
	if err != nil {
		return err
	}
	if r.votes == nil {
		r.votes = make(map[messageKey]reactionSet)
	}
	r.votes[at] = said.by

	words, order := make(map[string]string), make([]string, 0, len(poll.Answers))
	for _, class := range poll.Answers {
		if answer, ok := class.(*tg.PollAnswer); ok {
			words[optionKey(answer.Option)] = answer.Text.Text
			order = append(order, optionKey(answer.Option))
		}
	}
	counts := make([]PollResult, 0, len(results.Results))
	for _, one := range results.Results {
		count := PollResult{Option: words[optionKey(one.Option)], Votes: one.Voters, Voters: []string{}}
		for _, who := range sortedKeys(said.by) {
			if slices.Contains(said.by[who], optionKey(one.Option)) {
				count.Voters = append(count.Voters, who)
			}
		}
		slices.SortStableFunc(count.Voters, func(a, b string) int { return said.at[a] - said.at[b] })
		counts = append(counts, count)
	}
	original := r.session.messageID(at.chat, at.id)
	moved := false
	for _, who := range everyKey(was, said.by) {
		if sameChoice(was[who], said.by[who]) {
			continue
		}
		moved = true
		vote := PollVoteData{Question: poll.Question.Text, Selected: []string{}, Results: counts}
		for _, option := range order {
			if slices.Contains(said.by[who], option) {
				vote.Selected = append(vote.Selected, words[option])
			}
		}
		when := now
		if voted := said.at[who]; voted != 0 && len(vote.Selected) > 0 {
			when = unix(voted)
		}
		content := dataPart("poll_vote", vote)
		content.ReMessageID = original
		line := WebhookMessage{
			ExternalID: original + "/vote/" + who + "/" + hashOf(encoded(vote.Selected)) + "/" + stamp(when), ConversationAddress: at.chat,
			Content: content, Timestamp: stamp(when),
		}
		r.author(ctx, &line, who)
		f.on(&line)
		if who == r.session.Address {
			line.Status = sentStatus(when)
		}
		r.message(line)
	}
	if moved {
		return nil
	}
	content := dataPart("poll_tally", PollTallyData{Question: poll.Question.Text, Results: counts, Closed: poll.Closed})
	content.ReMessageID = original
	line := WebhookMessage{
		ExternalID: original + "/tally/" + hashOf(content.Data), ConversationAddress: at.chat,
		Content: content, Timestamp: stamp(now),
	}
	f.on(&line)
	r.message(line)
	return nil
}

// voters is who picked what on a poll as it stands: the account's own answer, which the
// counts carry; everybody's, where the poll names them; and, for whom Telegram does not
// name this time, what they had.
func (r *run) voters(ctx context.Context, at messageKey, poll tg.Poll, results tg.PollResults, was reactionSet) (picks, error) {
	said, whole := picks{by: reactionSet{}, at: map[string]int{}}, false
	if poll.PublicVoters {
		var err error
		if whole, err = r.readVoters(ctx, at, said); err != nil {
			return said, err
		}
		if !whole && !poll.MultipleChoice { // the last few of each option, who picked no other
			for _, one := range results.Results {
				for _, peer := range one.RecentVoters {
					if who := peerAddress(peer); said.by[who] == nil {
						said.add(who, one.Option, 0)
					}
				}
			}
		}
	}
	own := r.session.Address
	if !results.Min {
		delete(said.by, own)
		for _, one := range results.Results {
			if one.Chosen {
				said.add(own, one.Option, 0)
			}
		}
	}
	if !whole {
		for who, picked := range was {
			if said.by[who] == nil && (who != own || results.Min) {
				said.by[who] = picked
			}
		}
	}
	return said, nil
}

// readVoters reads a poll's voters whole into said, answering whether it did. Telegram
// tells them only to an account that voted, and never a channel's: then it answers what
// it has.
func (r *run) readVoters(ctx context.Context, at messageKey, said picks) (whole bool, err error) {
	api, err := r.session.api()
	if err != nil {
		return false, nil
	}
	peer, err := r.session.peers.input(ctx, at.chat)
	if err != nil {
		if errors.Is(err, errUnknownPeer) {
			return false, nil
		}
		return false, err
	}
	under := r.under
	if under == nil {
		under = r.m.limited
	}
	offset := ""
	for range VOTE_PAGES {
		req := &tg.MessagesGetPollVotesRequest{Peer: peer, ID: at.id, Limit: VOTE_PAGE}
		if offset != "" {
			req.SetOffset(offset)
		}
		var page *tg.MessagesVotesList
		if err := under(ctx, r.session, familyMembers, func(ctx context.Context) error {
			page, err = api.MessagesGetPollVotes(ctx, req)
			return err
		}); err != nil {
			if ctx.Err() != nil {
				return false, ctx.Err()
			}
			r.m.log.Debug("a poll's voters are not told", "session", r.session.key(), "chat", at.chat, "error", err)
			return false, nil
		}
		if err := r.session.peers.meet(ctx, page.Users, page.Chats); err != nil {
			return false, err
		}
		r.name(page.Users, page.Chats)
		for _, vote := range page.Votes {
			switch vote := vote.(type) {
			case *tg.MessagePeerVote:
				said.add(peerAddress(vote.Peer), vote.Option, vote.Date)
			case *tg.MessagePeerVoteMultiple:
				for _, option := range vote.Options {
					said.add(peerAddress(vote.Peer), option, vote.Date)
				}
			}
		}
		if offset = page.NextOffset; offset == "" {
			return true, nil
		}
	}
	return false, nil
}

// votesOn is who had picked what on a poll as of this run.
func (r *run) votesOn(ctx context.Context, at messageKey) (reactionSet, error) {
	return r.setOn(ctx, tableVotes, at, func(up *run) map[messageKey]reactionSet { return up.votes })
}

// sameChoice answers whether two sets of options are one.
func sameChoice(a, b []string) bool {
	return len(a) == len(b) && !slices.ContainsFunc(a, func(option string) bool { return !slices.Contains(b, option) })
}

// everyKey are the keys of both maps, in order.
func everyKey(a, b reactionSet) []string {
	keys := append(sortedKeys(a), sortedKeys(b)...)
	slices.SortFunc(keys, strings.Compare)
	return slices.Compact(keys)
}
