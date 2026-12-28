package main

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
)

// A text dispatch that answers a bot's message and names one of its options is that
// option's press (CONTRACT.md, Buttons). An inline button's is a call to the bot,
// which leaves no message; a reply keyboard's is its text, sent as an answer.

// pressAnswer is what a bot says on the spot to an inline button's press: a notice,
// Alert when it asks to be shown as one, or a link to open.
type pressAnswer struct {
	Text  string `json:"text,omitempty"`
	Alert bool   `json:"alert,omitempty"`
	URL   string `json:"url,omitempty"`
}

// press makes the press a text is, pressed false when it is none: the text answers
// no message, or one that offers nothing to press. Naming none of the options of
// one that has some is refused, listing them.
func (o *sending) press(ctx context.Context) (done sent, pressed bool, err error) {
	// a forward is a copy of another message, and answers nothing
	if o.content.ReMessageID == "" || o.content.Forwarded {
		return done, false, nil
	}
	at, err := o.session.parseMessageID(o.content.ReMessageID)
	if err != nil || at.chat != o.chat {
		return done, false, nil
	}
	choices, err := o.choicesOf(ctx, at)
	if err != nil {
		return done, false, err
	}
	if choices == nil || len(choices.Options) == 0 {
		return done, false, nil
	}
	said := strings.TrimSpace(o.content.Text)
	var picked *InteractiveOption
	titles := make([]string, 0, len(choices.Options))
	for i := range choices.Options {
		option := &choices.Options[i]
		title := clean(option.Title) // as a consumer is given it
		titles = append(titles, fmt.Sprintf("%q", title))
		if picked == nil && (strings.EqualFold(said, strings.TrimSpace(title)) || (option.ID != "" && said == option.ID)) {
			picked = option
		}
	}
	if picked == nil {
		return done, false, invalid("the text is none of that message's options: answer with one of %s, or write without replying to it",
			strings.Join(titles, ", "))
	}
	if choices.Form != "inline_keyboard" {
		done, err = o.text(ctx, MessageContent{Text: picked.Title, Entities: []TextEntity{}})
		return done, true, err
	}

	// Telegram knows a press by no id of the bridge's: one that may have been made is
	// not made again under its key.
	if o.once.interrupted {
		return done, true, &unconfirmed{once: true, cause: errors.New("the bridge stopped while it made this press")}
	}
	req := &tg.MessagesGetBotCallbackAnswerRequest{Peer: o.peer, MsgID: at.id}
	req.SetData(callbackData(picked.ID))
	var answer *tg.MessagesBotCallbackAnswer
	err = o.m.changing(ctx, o.session, familySend, o.chat, func(ctx context.Context) (err error) {
		answer, err = o.api.MessagesGetBotCallbackAnswer(ctx, req)
		return err
	})
	var lost *unconfirmed
	if errors.As(err, &lost) {
		lost.once = true
	}
	if err != nil && !tgerr.Is(err, "BOT_RESPONSE_TIMEOUT") { // a bot that says nothing was pressed all the same
		return done, false, err
	}
	done.id = fmt.Sprintf("%s/press/%s", o.session.messageID(at.chat, at.id), hashOf([]byte(picked.ID)))
	if answer != nil && (answer.Message != "" || answer.URL != "") {
		done.answer = &pressAnswer{Text: answer.Message, Alert: answer.Alert, URL: answer.URL}
	}
	return done, true, nil
}

// choicesOf is what a message offers, nil when it offers nothing. One the bridge
// does not remember is read, where a bot may have written it: a direct chat with a
// person has none.
func (o *sending) choicesOf(ctx context.Context, at messageKey) (*InteractiveData, error) {
	r := o.m.newRun(o.session, nil, nil)
	known, err := r.indexed(ctx, at)
	if err != nil {
		return nil, err
	}
	if known != nil {
		return known.choices, nil
	}
	if positive(at.chat) {
		if with, _, err := o.session.peers.get(ctx, at.chat); err != nil || with.kind != peerBot {
			return nil, err
		}
	}
	found, err := r.messageAt(ctx, at)
	if errors.Is(err, errNoMessage) || refusedForGood(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if msg, ok := found.(*tg.Message); ok {
		return r.part(ctx, at.chat, msg).choices, nil
	}
	return nil, nil
}
