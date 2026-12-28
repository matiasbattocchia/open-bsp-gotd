package main

import (
	"context"
	"slices"
	"strconv"
	"strings"
	"unicode/utf16"

	"github.com/gotd/td/tg"
)

// Formatting entities, Telegram's into the contract's (CONTRACT.md, Formatting
// entities). Offsets count UTF-16 units on both sides, and pass untouched, but where a NUL
// is left out of the text.

// words are a text and its entities, with no NUL: what comes after one is a unit nearer the
// start without it.
func (r *run) words(text string, from []tg.MessageEntityClass) (string, []TextEntity) {
	entities := r.entities(from)
	for {
		before, after, found := strings.Cut(text, "\x00")
		if !found {
			return text, entities
		}
		at := utf16Len(before)
		for i, entity := range entities {
			if entity.Offset > at {
				entities[i].Offset--
			} else if entity.Offset+entity.Length > at {
				entities[i].Length--
			}
		}
		text = before + after
	}
}

func (r *run) entities(from []tg.MessageEntityClass) []TextEntity {
	var entities []TextEntity
	for _, class := range from {
		if entity, ok := r.entity(class); ok {
			entities = append(entities, entity)
		}
	}
	return entities
}

func (r *run) entity(class tg.MessageEntityClass) (TextEntity, bool) {
	entity := TextEntity{Offset: class.GetOffset(), Length: class.GetLength()}
	switch is := class.(type) {
	case *tg.MessageEntityBold:
		entity.Type = "bold"
	case *tg.MessageEntityItalic:
		entity.Type = "italic"
	case *tg.MessageEntityUnderline:
		entity.Type = "underline"
	case *tg.MessageEntityStrike:
		entity.Type = "strike"
	case *tg.MessageEntitySpoiler:
		entity.Type = "spoiler"
	case *tg.MessageEntityCode:
		entity.Type = "code"
	case *tg.MessageEntityPre:
		entity.Type, entity.Language = "pre", is.Language
	case *tg.MessageEntityTextURL:
		entity.Type, entity.URL = "link", is.URL
	case *tg.MessageEntityBlockquote:
		entity.Type, entity.Collapsed = "quote", is.Collapsed
	case *tg.MessageEntityMentionName:
		entity.Type, entity.Address = "mention", userAddress(is.UserID)
	case *tg.MessageEntityMention:
		entity.Type = "mention"
	case *tg.MessageEntityURL:
		entity.Type = "url"
	case *tg.MessageEntityEmail:
		entity.Type = "email"
	case *tg.MessageEntityPhone:
		entity.Type = "phone"
	case *tg.MessageEntityHashtag:
		entity.Type = "hashtag"
	case *tg.MessageEntityCashtag:
		entity.Type = "cashtag"
	case *tg.MessageEntityBotCommand:
		entity.Type = "bot_command"
	case *tg.MessageEntityBankCard:
		entity.Type = "bank_card"
	case *tg.MessageEntityCustomEmoji:
		entity.Type, entity.ID = "custom_emoji", strconv.FormatInt(is.DocumentID, 10)
	case *tg.MessageEntityFormattedDate:
		entity.Type, entity.Date = "date", stamp(unix(is.Date))
	case *tg.MessageEntityTonAddress:
		entity.Type = "ton_address"
	default:
		return entity, false
	}
	return entity, true
}

// mentions are the people a text names, by its entities: by address, which is that of
// an @handle too when the bridge has met who goes by it.
func (r *run) mentions(ctx context.Context, text string, entities []TextEntity) []Mention {
	var named []Mention
	var units []uint16
	for _, entity := range entities {
		if entity.Type != "mention" {
			continue
		}
		if units == nil {
			units = utf16.Encode([]rune(text))
		}
		if entity.Offset < 0 || entity.Length < 0 || entity.Offset+entity.Length > len(units) {
			continue
		}
		said := string(utf16.Decode(units[entity.Offset : entity.Offset+entity.Length]))
		if entity.Address != "" {
			named = append(named, Mention{Address: entity.Address, Name: said})
			continue
		}
		handle := strings.TrimPrefix(said, "@")
		address, err := r.goesBy(ctx, handle)
		if err != nil {
			r.m.log.Warn("a mention is not placed", "session", r.session.key(), "error", err)
		}
		named = append(named, Mention{Address: address, Name: said, Username: handle})
	}
	return named
}

// goesBy is the address of who goes by an @handle, "" for one the bridge never met.
func (r *run) goesBy(ctx context.Context, handle string) (string, error) {
	if self := r.session.self.Load(); self != nil && goesBy(handle, self.Username, self.Usernames) {
		return r.session.Address, nil
	}
	for id, user := range r.users {
		if goesBy(handle, user.Username, user.Usernames) {
			return userAddress(id), nil
		}
	}
	return r.session.peers.goingBy(ctx, handle)
}

// goesBy answers whether an @handle is one of somebody's, whom Telegram lets have
// several, in whatever case it is spelled.
func goesBy(handle, username string, listed []tg.Username) bool {
	return handle != "" && (strings.EqualFold(handle, username) ||
		slices.ContainsFunc(listed, func(one tg.Username) bool { return one.Active && strings.EqualFold(handle, one.Username) }))
}
