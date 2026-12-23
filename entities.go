package main

import (
	"strconv"
	"strings"
	"unicode/utf16"

	"github.com/gotd/td/tg"
)

// Formatting entities, Telegram's into the contract's (CONTRACT.md, Formatting
// entities). Offsets count UTF-16 units on both sides, and pass untouched.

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
		entity.Type, entity.Address = "mention", r.person(is.UserID)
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

// mentions are the people a text names, by its entities: by address, or by the
// @handle it spells.
func mentions(text string, entities []TextEntity) []Mention {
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
		named = append(named, Mention{Name: said, Username: strings.TrimPrefix(said, "@")})
	}
	return named
}
