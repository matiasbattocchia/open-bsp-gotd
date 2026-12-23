package main

import (
	"cmp"
	"regexp"
	"slices"
	"strings"
	"unicode/utf16"
)

// A dispatch's text that comes with no entities is markdown (API.md, Formatting),
// the marks open-bsp-whatsmeow turns into WhatsApp's, here into entities beside a
// plain text: `**bold**` and `__bold__`, `*italic*` and `_italic_`, `~~strike~~`,
// `[text](url)`, code in backquotes, a fenced block with its language, `# headings`
// in bold and `> quotes`. A marker only counts when it would render: non-space text on the
// inside, no letter or digit against it on the outside, on one line. Anything else
// (a_b.pdf, 2*3) is literal and survives untouched.
//
// The marks are found in passes over the whole text, each leaving a rune of its own
// where a style opens and closes; what no pass may look into (code, a link's
// address) stands aside meanwhile, one rune in its place. The runes are Unicode's
// noncharacters, which no text holds.

const (
	mdAside     = '\uFDD0' // something set aside, in the order it was found
	mdBoldOn    = '\uFDD1'
	mdBoldOff   = '\uFDD2'
	mdItalicOn  = '\uFDD3'
	mdItalicOff = '\uFDD4'
	mdStrikeOn  = '\uFDD5'
	mdStrikeOff = '\uFDD6'
	mdLinkOn    = '\uFDD7'
	mdLinkOff   = '\uFDD8' // its address set aside after it
	mdQuoteOn   = '\uFDD9'
	mdQuoteOff  = '\uFDDA'
)

var (
	// A fenced block, its language when the fence's line names one; code; a link; an
	// address written out, whose own `_` and `*` are no marks.
	mdAsideRe = regexp.MustCompile("(?s)```(?:([\\w+#.-]+)\n)?(.*?)```" +
		"|`([^`\n]+)`" +
		`|\[([^\[\]\n]+)\]\(((?:https?|tg|ton)://[^\s()]+(?:\([^\s()]*\)[^\s()]*)*|mailto:[^\s()]+)\)` +
		`|((?:https?|tg|ton)://[^\s<>*]*[^\s<>*_~.,;:!?)\]])`)

	mdHeaderRe = regexp.MustCompile(`(?m)^#+[ \t]+(.*)$`)
	mdBoldRe   = regexp.MustCompile(`\*\*([^\s*](?:.*?[^\s*])??)\*\*`)
	mdBoldUsRe = regexp.MustCompile(`__([^\s_](?:.*?[^\s_])??)__`)
	mdStrikeRe = regexp.MustCompile(`~~([^\s~](?:.*?[^\s~])??)~~`)

	// (boundary) * (non-space ... non-space, same line, no *) * (boundary). Go's RE2
	// has no lookarounds, so the trailing boundary is consumed and written again, and
	// the pass is repeated for the markers whose leading boundary the one before
	// consumed ("*a* *b*").
	mdItalicRe   = regexp.MustCompile(`(^|[^\pL\pN*])\*([^\s*](?:[^*\n]*?[^\s*])??)\*($|[^\pL\pN*])`)
	mdItalicUsRe = regexp.MustCompile(`(^|[^\pL\pN_])_([^\s_](?:[^_\n]*?[^\s_])??)_($|[^\pL\pN_])`)
)

// aside is what a pass may not look into: a stretch of the text as it stands, with
// the entity it is, or a link's address.
type aside struct {
	text   string
	entity TextEntity
}

func wrap(text string, re *regexp.Regexp, on, off rune) string {
	return re.ReplaceAllString(text, string(on)+"${1}"+string(off))
}

func wrapBounded(text string, re *regexp.Regexp, on, off rune) string {
	for {
		replaced := re.ReplaceAllString(text, "${1}"+string(on)+"${2}"+string(off)+"${3}")
		if replaced == text {
			return replaced
		}
		text = replaced
	}
}

// fromMarkdown reads a text's marks into its entities, the text left without them.
func fromMarkdown(text string) (string, []TextEntity) {
	text = strings.Map(func(r rune) rune {
		if r >= mdAside && r <= mdQuoteOff {
			return -1
		}
		return r
	}, strings.ReplaceAll(text, "\r\n", "\n"))

	var held []aside
	var links []string
	hold := func(one aside) string {
		held = append(held, one)
		return string(mdAside)
	}
	var found strings.Builder
	last := 0
	for _, at := range mdAsideRe.FindAllStringSubmatchIndex(text, -1) {
		group := func(n int) (string, bool) {
			if at[2*n] < 0 {
				return "", false
			}
			return text[at[2*n]:at[2*n+1]], true
		}
		found.WriteString(text[last:at[0]])
		last = at[1]
		if block, ok := group(2); ok {
			language, _ := group(1)
			block = strings.TrimSuffix(strings.TrimPrefix(block, "\n"), "\n")
			found.WriteString(hold(aside{text: block, entity: TextEntity{Type: "pre", Language: language}}))
		} else if code, ok := group(3); ok {
			found.WriteString(hold(aside{text: code, entity: TextEntity{Type: "code"}}))
		} else if words, ok := group(4); ok {
			address, _ := group(5)
			links = append(links, address)
			found.WriteString(string(mdLinkOn) + words + string(mdLinkOff))
		} else {
			address, _ := group(6)
			found.WriteString(hold(aside{text: address}))
		}
	}
	found.WriteString(text[last:])
	text = found.String()

	text = quoteLines(text)
	text = wrap(text, mdHeaderRe, mdBoldOn, mdBoldOff)
	text = wrap(text, mdBoldRe, mdBoldOn, mdBoldOff)
	text = wrap(text, mdBoldUsRe, mdBoldOn, mdBoldOff)
	text = wrapBounded(text, mdItalicRe, mdItalicOn, mdItalicOff)
	text = wrapBounded(text, mdItalicUsRe, mdItalicOn, mdItalicOff)
	text = wrap(text, mdStrikeRe, mdStrikeOn, mdStrikeOff)

	var (
		plain    strings.Builder
		units    int
		entities []TextEntity
		open     []TextEntity
	)
	write := func(part string) int {
		plain.WriteString(part)
		n := utf16Len(part)
		units += n
		return n
	}
	begin := func(kind string) { open = append(open, TextEntity{Type: kind, Offset: units}) }
	end := func(kind, url string) {
		for i := len(open) - 1; i >= 0; i-- {
			if open[i].Type != kind {
				continue
			}
			entity := open[i]
			open = slices.Delete(open, i, i+1)
			if entity.Length, entity.URL = units-entity.Offset, url; entity.Length > 0 {
				entities = append(entities, entity)
			}
			return
		}
	}
	for _, r := range text {
		switch r {
		case mdAside:
			one := held[0]
			held = held[1:]
			one.entity.Offset = units
			if one.entity.Length = write(one.text); one.entity.Type != "" && one.entity.Length > 0 {
				entities = append(entities, one.entity)
			}
		case mdBoldOn:
			begin("bold")
		case mdBoldOff:
			end("bold", "")
		case mdItalicOn:
			begin("italic")
		case mdItalicOff:
			end("italic", "")
		case mdStrikeOn:
			begin("strike")
		case mdStrikeOff:
			end("strike", "")
		case mdQuoteOn:
			begin("quote")
		case mdQuoteOff:
			end("quote", "")
		case mdLinkOn:
			begin("link")
		case mdLinkOff:
			end("link", links[0])
			links = links[1:]
		default:
			write(string(r))
		}
	}
	sortEntities(entities)
	return plain.String(), entities
}

// quoteLines marks each run of lines that begin with `>` as one quote.
func quoteLines(text string) string {
	if !strings.Contains(text, ">") {
		return text
	}
	lines, quoted := strings.Split(text, "\n"), false
	for i, line := range lines {
		words, quote := strings.CutPrefix(line, ">")
		if quote {
			line = strings.TrimPrefix(words, " ")
			if !quoted {
				line = string(mdQuoteOn) + line
			}
		}
		if next := i + 1; quote && (next == len(lines) || !strings.HasPrefix(lines[next], ">")) {
			line += string(mdQuoteOff)
		}
		lines[i], quoted = line, quote
	}
	return strings.Join(lines, "\n")
}

func utf16Len(text string) (units int) {
	for _, r := range text {
		units += max(1, utf16.RuneLen(r))
	}
	return units
}

func sortEntities(entities []TextEntity) {
	slices.SortStableFunc(entities, func(a, b TextEntity) int {
		return cmp.Or(cmp.Compare(a.Offset, b.Offset), cmp.Compare(b.Length, a.Length))
	})
}

// nameMentions adds a mention to each `@Name` token a dispatch's mentions give an
// address for, the longest name first, so "@Ana María" is not half-claimed by
// "@Ana". A stretch that already mentions somebody is left as it is.
func nameMentions(text string, entities []TextEntity, named []Mention) []TextEntity {
	named = slices.DeleteFunc(slices.Clone(named), func(one Mention) bool { return one.Address == "" || one.Name == "" })
	if len(named) == 0 {
		return entities
	}
	slices.SortStableFunc(named, func(a, b Mention) int { return cmp.Compare(len(b.Name), len(a.Name)) })
	taken := func(offset, length int) bool {
		return slices.ContainsFunc(entities, func(one TextEntity) bool {
			return one.Type == "mention" && offset < one.Offset+one.Length && one.Offset < offset+length
		})
	}
	for _, one := range named {
		token := "@" + strings.TrimPrefix(one.Name, "@")
		for from := 0; ; {
			at := strings.Index(text[from:], token)
			if at < 0 {
				break
			}
			at += from
			offset, length := utf16Len(text[:at]), utf16Len(token)
			if !taken(offset, length) {
				entities = append(entities, TextEntity{Type: "mention", Offset: offset, Length: length, Address: one.Address})
			}
			from = at + len(token)
		}
	}
	sortEntities(entities)
	return entities
}
