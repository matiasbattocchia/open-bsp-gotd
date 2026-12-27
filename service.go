package main

import (
	"reflect"
	"slices"
	"strings"
	"unicode"

	"github.com/gotd/td/tg"
)

// A service message the contract has no line of its own for goes by Telegram's name for
// it, `unknown`, and with what it says: a payment's amount, a gift's days, a game's score,
// the words of one an application wrote. Telegram adds kinds with every layer, so what each
// holds is read by the type of its fields, and one gotd learns tomorrow is told as well.
//
// What opens something is never said: codes to redeem, a payment's own ids, documents
// and the numbers Telegram names its things by.

// withheld are the fields a consumer is not told of, beside every id.
var withheld = []string{"Payload", "Charge", "Info", "Credentials", "Values", "Types", "Slug", "InvoiceSlug", "PrepaidUpgradeHash", "Topic", "Data"}

// people are the ids that name a person.
var peopleFields = []string{"Users", "UserID", "NewCreatorID", "BotID", "InviterID", "AutoSettingFrom"}

// serviceData is what a service message holds, `type` its name; nil when it is its name
// and nothing more.
func (r *run) serviceData(action tg.MessageActionClass) map[string]any {
	data := make(map[string]any)
	of := reflect.Indirect(reflect.ValueOf(action))
	if of.Kind() != reflect.Struct {
		return nil
	}
	_, optional := of.Type().FieldByName("Flags") // it may leave a number out, which is then 0
	for i := range of.NumField() {
		name := of.Type().Field(i).Name
		if slices.Contains(withheld, name) {
			continue
		}
		person := slices.Contains(peopleFields, name)
		if strings.HasSuffix(name, "ID") && !person && of.Field(i).Kind() != reflect.Interface {
			continue
		}
		if value := r.plain(name, of.Field(i).Interface(), person, optional); value != nil {
			data[snake(strings.TrimSuffix(name, "ID"))] = value
		}
	}
	if len(data) == 0 {
		return nil
	}
	data["type"] = actionName(action)
	return data
}

// plain is a field as JSON carries it, nil for one that says nothing.
func (r *run) plain(name string, value any, person, optional bool) any {
	switch value := value.(type) {
	case bool:
		if value {
			return true
		}
	case int:
		switch {
		case value == 0 && optional:
		case strings.HasSuffix(name, "Date") || strings.HasSuffix(name, "At") || name == "Expires":
			return stamp(unix(value))
		default:
			return value
		}
	case int64:
		switch {
		case value == 0 && optional:
		case person:
			return userAddress(value)
		default:
			return value
		}
	case string:
		if value != "" {
			return clean(value)
		}
	case []int:
		if len(value) > 0 {
			return value
		}
	case []int64:
		if person && len(value) > 0 {
			named := make([]string, len(value))
			for i, id := range value {
				named[i] = userAddress(id)
			}
			return named
		}
	case tg.TextWithEntities:
		if value.Text != "" {
			return clean(value.Text)
		}
	case []tg.TodoItem:
		titles := make([]string, len(value))
		for i, item := range value {
			titles[i] = clean(item.Title.Text)
		}
		return titles
	case []tg.PeerClass:
		named := make([]string, len(value))
		for i, peer := range value {
			named[i] = peerAddress(peer)
		}
		return named
	// an interface that holds nothing matches none of these
	case tg.PeerClass:
		return peerAddress(value)
	case tg.PollAnswerClass:
		if answer, ok := value.(*tg.PollAnswer); ok {
			return clean(answer.Text.Text)
		}
	case tg.StarsAmountClass:
		switch amount := value.(type) {
		case *tg.StarsAmount:
			return map[string]any{"currency": "XTR", "amount": amount.Amount}
		case *tg.StarsTonAmount:
			return map[string]any{"currency": "TON", "amount": amount.Amount}
		}
	case tg.StarGiftClass:
		switch gift := value.(type) {
		case *tg.StarGift:
			return map[string]any{"title": clean(gift.Title), "stars": gift.Stars}
		case *tg.StarGiftUnique:
			return map[string]any{"title": clean(gift.Title), "number": gift.Num}
		}
	case tg.BotAppClass:
		if app, ok := value.(*tg.BotApp); ok {
			return clean(app.Title)
		}
	}
	return nil
}

// snake is a field's name as the wire spells names.
func snake(name string) string {
	var out strings.Builder
	runes := []rune(name)
	for i, letter := range runes {
		if unicode.IsUpper(letter) && i > 0 && (unicode.IsLower(runes[i-1]) || (i+1 < len(runes) && unicode.IsLower(runes[i+1]))) {
			out.WriteByte('_')
		}
		out.WriteRune(unicode.ToLower(letter))
	}
	return out.String()
}
