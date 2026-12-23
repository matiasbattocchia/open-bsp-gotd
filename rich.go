package main

import (
	"slices"
	"strconv"
	"strings"
	"unicode/utf16"

	"github.com/gotd/td/tg"
)

// A rich message is a document: headings, lists, tables, quotes, each with text
// of its own formatting (`rich_message`). The contract says a text and its
// formatting as two, so the document is laid out as lines and its marks as entities
// over them (CONTRACT.md, Messages). What is no text of its own, a picture or a file
// inside it, has no place there.

type richText struct {
	r        *run
	text     strings.Builder
	units    int
	entities []TextEntity
}

func (r *run) flatten(blocks []tg.PageBlockClass) (string, []TextEntity) {
	doc := &richText{r: r}
	doc.blocks(blocks, "")
	text := strings.TrimRight(doc.text.String(), "\n")
	length := len(utf16.Encode([]rune(text)))
	entities := doc.entities[:0]
	for _, entity := range doc.entities {
		if entity.Offset >= length {
			continue
		}
		entity.Length = min(entity.Length, length-entity.Offset)
		if entity.Length > 0 {
			entities = append(entities, entity)
		}
	}
	slices.SortStableFunc(entities, func(a, b TextEntity) int { return a.Offset - b.Offset })
	if len(entities) == 0 {
		return text, nil
	}
	return text, entities
}

func (d *richText) put(text string) {
	d.text.WriteString(text)
	d.units += len(utf16.Encode([]rune(text)))
}

// marked puts what do does under an entity.
func (d *richText) marked(entity TextEntity, do func()) {
	entity.Offset = d.units
	do()
	if entity.Length = d.units - entity.Offset; entity.Length > 0 && entity.Type != "" {
		d.entities = append(d.entities, entity)
	}
}

// line puts a line of its own.
func (d *richText) line(indent string, do func()) {
	before := d.units
	d.put(indent)
	start := d.units
	do()
	if d.units == start { // nothing said: the indent goes too
		text := d.text.String()
		d.text.Reset()
		d.text.WriteString(strings.TrimSuffix(text, indent))
		d.units = before
		return
	}
	d.put("\n")
}

func (d *richText) blocks(blocks []tg.PageBlockClass, indent string) {
	for _, class := range blocks {
		d.block(class, indent)
	}
}

func (d *richText) block(class tg.PageBlockClass, indent string) {
	say := func(text tg.RichTextClass) { d.line(indent, func() { d.rich(text) }) }
	as := func(kind string, text tg.RichTextClass) {
		d.line(indent, func() { d.marked(TextEntity{Type: kind}, func() { d.rich(text) }) })
	}
	caption := func(c tg.PageCaption) { say(c.Text); say(c.Credit) }
	switch block := class.(type) {
	case *tg.PageBlockTitle:
		as("bold", block.Text)
	case *tg.PageBlockSubtitle:
		as("bold", block.Text)
	case *tg.PageBlockHeader:
		as("bold", block.Text)
	case *tg.PageBlockSubheader:
		as("bold", block.Text)
	case *tg.PageBlockKicker:
		as("bold", block.Text)
	case *tg.PageBlockParagraph:
		say(block.Text)
	case *tg.PageBlockFooter:
		say(block.Text)
	case *tg.PageBlockThinking:
		say(block.Text)
	case *tg.PageBlockAuthorDate:
		say(block.Author)
	case *tg.PageBlockPreformatted:
		d.line(indent, func() {
			d.marked(TextEntity{Type: "pre", Language: block.Language}, func() { d.rich(block.Text) })
		})
	case *tg.PageBlockMath:
		d.line(indent, func() { d.marked(TextEntity{Type: "code"}, func() { d.put(block.Source) }) })
	case *tg.PageBlockDivider:
		d.line(indent, func() { d.put("---") })
	case *tg.PageBlockBlockquote:
		d.marked(TextEntity{Type: "quote", Collapsed: block.Collapsed}, func() { say(block.Text); say(block.Caption) })
	case *tg.PageBlockPullquote:
		d.marked(TextEntity{Type: "quote"}, func() { say(block.Text); say(block.Caption) })
	case *tg.PageBlockBlockquoteBlocks:
		d.marked(TextEntity{Type: "quote", Collapsed: block.Collapsed}, func() { d.blocks(block.Blocks, indent); say(block.Caption) })
	case *tg.PageBlockDetails:
		as("bold", block.Title)
		d.blocks(block.Blocks, indent)
	case *tg.PageBlockList:
		for _, class := range block.Items {
			switch item := class.(type) {
			case *tg.PageListItemText:
				d.line(indent, func() { d.put(bullet("-", item.Checkbox, item.Checked)); d.rich(item.Text) })
			case *tg.PageListItemBlocks:
				d.line(indent, func() { d.put(strings.TrimRight(bullet("-", item.Checkbox, item.Checked), " ")) })
				d.blocks(item.Blocks, indent+"  ")
			}
		}
	case *tg.PageBlockOrderedList:
		at := max(1, block.Start)
		for _, class := range block.Items {
			switch item := class.(type) {
			case *tg.PageListOrderedItemText:
				d.line(indent, func() { d.put(bullet(ordinal(item.Num, at), item.Checkbox, item.Checked)); d.rich(item.Text) })
			case *tg.PageListOrderedItemBlocks:
				d.line(indent, func() { d.put(strings.TrimRight(bullet(ordinal(item.Num, at), item.Checkbox, item.Checked), " ")) })
				d.blocks(item.Blocks, indent+"  ")
			}
			at++
		}
	case *tg.PageBlockTable:
		as("bold", block.Title)
		for _, row := range block.Rows {
			d.line(indent, func() {
				for i, cell := range row.Cells {
					if i > 0 {
						d.put(" | ")
					}
					d.rich(cell.Text)
				}
			})
		}
	case *tg.PageBlockCover:
		d.block(block.Cover, indent)
	case *tg.PageBlockCollage:
		d.blocks(block.Items, indent)
		caption(block.Caption)
	case *tg.PageBlockSlideshow:
		d.blocks(block.Items, indent)
		caption(block.Caption)
	case *tg.PageBlockPhoto:
		caption(block.Caption)
	case *tg.PageBlockVideo:
		caption(block.Caption)
	case *tg.PageBlockAudio:
		caption(block.Caption)
	case *tg.PageBlockDocument:
		caption(block.Caption)
	case *tg.PageBlockMap:
		caption(block.Caption)
	case *tg.PageBlockEmbed:
		caption(block.Caption)
	case *tg.PageBlockButtonRow:
		d.line(indent, func() {
			for i, button := range block.Buttons {
				if i > 0 {
					d.put(" ")
				}
				d.button(button.Text, button.Type)
			}
		})
	}
}

func bullet(mark string, box, ticked bool) string {
	switch {
	case box && ticked:
		return mark + " [x] "
	case box:
		return mark + " [ ] "
	}
	return mark + " "
}

func ordinal(said string, at int) string {
	if said == "" {
		said = strconv.Itoa(at)
	}
	return strings.TrimRight(said, ".") + "."
}

func (d *richText) button(text tg.RichTextClass, class tg.InlineButtonTypeClass) {
	entity := TextEntity{}
	switch kind := class.(type) {
	case *tg.InlineButtonTypeURL:
		entity = TextEntity{Type: "link", URL: kind.URL}
	case *tg.InlineButtonTypeURLAuth:
		entity = TextEntity{Type: "link", URL: kind.URL}
	case *tg.InlineButtonTypeWebView:
		entity = TextEntity{Type: "link", URL: kind.URL}
	}
	d.marked(entity, func() { d.rich(text) })
}

func (d *richText) rich(class tg.RichTextClass) {
	under := func(entity TextEntity, text tg.RichTextClass) { d.marked(entity, func() { d.rich(text) }) }
	switch text := class.(type) {
	case *tg.TextPlain:
		d.put(text.Text)
	case *tg.TextConcat:
		for _, one := range text.Texts {
			d.rich(one)
		}
	case *tg.TextBold:
		under(TextEntity{Type: "bold"}, text.Text)
	case *tg.TextItalic:
		under(TextEntity{Type: "italic"}, text.Text)
	case *tg.TextUnderline:
		under(TextEntity{Type: "underline"}, text.Text)
	case *tg.TextStrike:
		under(TextEntity{Type: "strike"}, text.Text)
	case *tg.TextFixed:
		under(TextEntity{Type: "code"}, text.Text)
	case *tg.TextSpoiler:
		under(TextEntity{Type: "spoiler"}, text.Text)
	case *tg.TextURL:
		under(TextEntity{Type: "link", URL: text.URL}, text.Text)
	case *tg.TextEmail:
		under(TextEntity{Type: "email"}, text.Text)
	case *tg.TextAutoEmail:
		under(TextEntity{Type: "email"}, text.Text)
	case *tg.TextPhone:
		under(TextEntity{Type: "phone"}, text.Text)
	case *tg.TextAutoPhone:
		under(TextEntity{Type: "phone"}, text.Text)
	case *tg.TextAutoURL:
		under(TextEntity{Type: "url"}, text.Text)
	case *tg.TextMention:
		under(TextEntity{Type: "mention"}, text.Text)
	case *tg.TextMentionName:
		under(TextEntity{Type: "mention", Address: d.r.person(text.UserID)}, text.Text)
	case *tg.TextHashtag:
		under(TextEntity{Type: "hashtag"}, text.Text)
	case *tg.TextCashtag:
		under(TextEntity{Type: "cashtag"}, text.Text)
	case *tg.TextBotCommand:
		under(TextEntity{Type: "bot_command"}, text.Text)
	case *tg.TextBankCard:
		under(TextEntity{Type: "bank_card"}, text.Text)
	case *tg.TextTonAddress:
		under(TextEntity{Type: "ton_address"}, text.Text)
	case *tg.TextDate:
		under(TextEntity{Type: "date", Date: stamp(unix(text.Date))}, text.Text)
	case *tg.TextCustomEmoji:
		d.marked(TextEntity{Type: "custom_emoji", ID: strconv.FormatInt(text.DocumentID, 10)}, func() { d.put(text.Alt) })
	case *tg.TextMath:
		d.marked(TextEntity{Type: "code"}, func() { d.put(text.Source) })
	case *tg.TextSubscript:
		d.rich(text.Text)
	case *tg.TextSuperscript:
		d.rich(text.Text)
	case *tg.TextMarked:
		d.rich(text.Text)
	case *tg.TextAnchor:
		d.rich(text.Text)
	case *tg.TextDiff:
		d.rich(text.Text)
	case *tg.TextButton:
		d.button(text.Text, text.Type)
	}
}
