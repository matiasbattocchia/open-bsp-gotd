package main

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"

	"github.com/gotd/td/tg"
)

// A rich message is a document: headings, lists, tables, pictures, buttons, each with
// text of its own formatting (`rich_message`). It is said twice. Its text is laid out as
// the message's own, a line for each of its lines, with its marks as entities over them,
// and its first medium is the message's file, so that whoever knows nothing of documents
// reads it as a captioned picture or a text. And the document itself is beside them, block
// by block, each saying which stretch of that text is its own (RichDocument).

// RichDocument is a message that is a document, as its author laid it out (API.md,
// Documents).
type RichDocument struct {
	Blocks []RichBlock `json:"blocks"`
	// It goes on, and Telegram did not hand over the rest.
	Truncated bool `json:"truncated,omitempty"`
}

// RichBlock is a block of a document. Type is Telegram's word for it: `paragraph`,
// `heading1`, `photo`, `table`. Offset and Length are what of the message's text it
// lays out, the blocks within it included, in UTF-16 units as an entity's are.
type RichBlock struct {
	Type   string `json:"type"`
	Offset int    `json:"offset"`
	Length int    `json:"length"`

	// A medium's kind and its file, fetched as any; no uri when Telegram has it no more.
	Kind string       `json:"kind,omitempty"`
	File *FilePayload `json:"file,omitempty"`
	// The point of a map, the address of an embed or of what a picture links to, the
	// language of a preformatted text.
	Location *LocationData `json:"location,omitempty"`
	URL      string        `json:"url,omitempty"`
	Language string        `json:"language,omitempty"`
	// Whether a list's item is ticked, absent from one with no box.
	Checked *bool `json:"checked,omitempty"`
	// A table's cell: one of its heading, and how many columns and rows it takes, when
	// more than one.
	Header  bool `json:"header,omitempty"`
	Colspan int  `json:"colspan,omitempty"`
	Rowspan int  `json:"rowspan,omitempty"`

	Blocks []RichBlock `json:"blocks,omitempty"`
	// A block the bridge does not read: its name is all that is said of it.
	Unread bool `json:"unread,omitempty"`
}

// files calls do with each file the document names.
func (d *RichDocument) files(do func(*FilePayload)) {
	var walk func([]RichBlock)
	walk = func(blocks []RichBlock) {
		for i := range blocks {
			if blocks[i].File != nil {
				do(blocks[i].File)
			}
			walk(blocks[i].Blocks)
		}
	}
	if d != nil {
		walk(d.Blocks)
	}
}

// copied is the document again, none of it shared.
func (d *RichDocument) copied() *RichDocument {
	var again RichDocument
	if err := json.Unmarshal(encoded(d), &again); err != nil {
		panic(err) // of a shape the bridge itself wrote
	}
	return &again
}

// richText lays a document out.
type richText struct {
	r         *run
	text      strings.Builder
	units     int
	entities  []TextEntity
	blocksAt  []RichBlock // of the block being read, as they are read
	photos    map[int64]tg.PhotoClass
	documents map[int64]tg.DocumentClass
	where     mediumSource
	first     *part // its first medium
	media     []StreamMedium
	choices   InteractiveData
	rows      int
	truncated bool
}

// document reads a message's document, nil when it is none.
func (r *run) document(ctx context.Context, chat string, msg *tg.Message) *richText {
	rich, ok := msg.GetRichMessage()
	if !ok || len(rich.Blocks) == 0 {
		return nil
	}
	if rich.Part {
		whole, err := r.wholeDocument(ctx, chat, msg.ID)
		if err == nil && len(whole.Blocks) > 0 {
			rich = whole
		} else {
			r.m.log.Warn("the rest of a document is not read", "session", r.session.key(), "chat", chat, "error", err)
		}
	}
	d := &richText{
		r: r, photos: map[int64]tg.PhotoClass{}, documents: map[int64]tg.DocumentClass{},
		where: mediumSource{Chat: chat, Message: msg.ID}, choices: InteractiveData{Form: "inline_keyboard"},
	}
	for _, photo := range rich.Photos {
		d.photos[photo.GetID()] = photo
	}
	for _, document := range rich.Documents {
		d.documents[document.GetID()] = document
	}
	d.blocks(rich.Blocks, "")
	d.trim()
	d.truncated = rich.Part
	return d
}

// wholeDocument reads all of a document that came in part.
func (r *run) wholeDocument(ctx context.Context, chat string, id int) (tg.RichMessage, error) {
	api, err := r.session.api()
	if err != nil {
		return tg.RichMessage{}, err
	}
	var found tg.MessagesMessagesClass
	if err := r.m.limited(ctx, r.session, familyHistory, func(ctx context.Context) error {
		peer, err := r.session.peers.input(ctx, chat)
		if err != nil {
			return err
		}
		found, err = api.MessagesGetRichMessage(ctx, &tg.MessagesGetRichMessageRequest{Peer: peer, ID: id})
		return err
	}); err != nil {
		return tg.RichMessage{}, err
	}
	msgs, ok := found.AsModified()
	if !ok {
		return tg.RichMessage{}, errNoMessage
	}
	if err := r.session.peers.meet(ctx, msgs.GetUsers(), msgs.GetChats()); err != nil {
		return tg.RichMessage{}, err
	}
	r.name(msgs.GetUsers(), msgs.GetChats())
	for _, class := range msgs.GetMessages() {
		if msg, ok := class.(*tg.Message); ok && msg.ID == id {
			if rich, ok := msg.GetRichMessage(); ok {
				return rich, nil
			}
		}
	}
	return tg.RichMessage{}, errNoMessage
}

// trim takes the lines left empty at the end off the text, and off what lies over it.
func (d *richText) trim() {
	text := strings.TrimRight(d.text.String(), "\n")
	length := len(utf16.Encode([]rune(text)))
	d.text.Reset()
	d.text.WriteString(text)
	var entities []TextEntity
	for _, entity := range d.entities {
		if entity.Length = min(entity.Length, length-entity.Offset); entity.Length > 0 {
			entities = append(entities, entity)
		}
	}
	slices.SortStableFunc(entities, func(a, b TextEntity) int { return a.Offset - b.Offset })
	d.entities = entities
	var walk func([]RichBlock)
	walk = func(blocks []RichBlock) {
		for i := range blocks {
			blocks[i].Offset = min(blocks[i].Offset, length)
			blocks[i].Length = min(blocks[i].Length, length-blocks[i].Offset)
			walk(blocks[i].Blocks)
		}
	}
	walk(d.blocksAt)
}

// said is the document as the message's part carries it.
func (d *richText) said() *RichDocument {
	return &RichDocument{Blocks: d.blocksAt, Truncated: d.truncated}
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

// within reads one block: what do puts, and the blocks it reads, are its own.
func (d *richText) within(kind string, do func(block *RichBlock)) {
	block := RichBlock{Type: kind, Offset: d.units}
	beside := d.blocksAt
	d.blocksAt = nil
	do(&block)
	block.Blocks, d.blocksAt = d.blocksAt, beside
	if block.Length = d.units - block.Offset; block.Length > 0 && strings.HasSuffix(d.text.String(), "\n") {
		block.Length-- // the end of its last line
	}
	d.blocksAt = append(d.blocksAt, block)
}

// blockWord is Telegram's word for a block, or for a piece of text.
func blockWord(name, prefix string) string {
	word := strings.TrimPrefix(name, prefix)
	return strings.ToLower(word[:1]) + word[1:]
}

func (d *richText) block(class tg.PageBlockClass, indent string) {
	d.within(blockWord(class.TypeName(), "pageBlock"), func(own *RichBlock) { d.lay(own, class, indent) })
}

// lay puts a block's lines, and what it is that no line says.
func (d *richText) lay(own *RichBlock, class tg.PageBlockClass, indent string) {
	say := func(text tg.RichTextClass) { d.line(indent, func() { d.rich(text) }) }
	as := func(kind string, text tg.RichTextClass) {
		d.line(indent, func() { d.marked(TextEntity{Type: kind}, func() { d.rich(text) }) })
	}
	put := func(words string) { d.line(indent, func() { d.put(clean(words)) }) }
	link := func(words, url string) {
		d.line(indent, func() { d.marked(TextEntity{Type: "link", URL: url}, func() { d.put(clean(words)) }) })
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
	case *tg.PageBlockHeading1:
		as("bold", block.Text)
	case *tg.PageBlockHeading2:
		as("bold", block.Text)
	case *tg.PageBlockHeading3:
		as("bold", block.Text)
	case *tg.PageBlockHeading4:
		as("bold", block.Text)
	case *tg.PageBlockHeading5:
		as("bold", block.Text)
	case *tg.PageBlockHeading6:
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
		d.line(indent, func() {
			start := d.units
			d.rich(block.Author)
			if block.PublishedDate != 0 {
				if d.units > start {
					d.put(", ")
				}
				at := unix(block.PublishedDate)
				d.marked(TextEntity{Type: "date", Date: stamp(at)}, func() { d.put(at.Format(time.DateOnly)) })
			}
		})
	case *tg.PageBlockPreformatted:
		own.Language = block.Language
		d.line(indent, func() {
			d.marked(TextEntity{Type: "pre", Language: block.Language}, func() { d.rich(block.Text) })
		})
	case *tg.PageBlockMath:
		d.line(indent, func() { d.marked(TextEntity{Type: "code"}, func() { d.put(block.Source) }) })
	case *tg.PageBlockDivider:
		put("---")
	case *tg.PageBlockAnchor: // a place links lead to, with nothing to read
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
				d.item(item.Checkbox, item.Checked, func() {
					d.line(indent, func() { d.put(bullet("-", item.Checkbox, item.Checked)); d.rich(item.Text) })
				})
			case *tg.PageListItemBlocks:
				d.item(item.Checkbox, item.Checked, func() {
					put(strings.TrimRight(bullet("-", item.Checkbox, item.Checked), " "))
					d.blocks(item.Blocks, indent+"  ")
				})
			}
		}
	case *tg.PageBlockOrderedList:
		at, step := max(1, block.Start), 1
		if block.Reversed {
			if step = -1; block.Start == 0 {
				at = len(block.Items)
			}
		}
		for _, class := range block.Items {
			if own, ok := class.(interface{ GetValue() (int, bool) }); ok {
				if value, said := own.GetValue(); said {
					at = value
				}
			}
			switch item := class.(type) {
			case *tg.PageListOrderedItemText:
				d.item(item.Checkbox, item.Checked, func() {
					d.line(indent, func() { d.put(bullet(ordinal(item.Num, at), item.Checkbox, item.Checked)); d.rich(item.Text) })
				})
			case *tg.PageListOrderedItemBlocks:
				d.item(item.Checkbox, item.Checked, func() {
					put(strings.TrimRight(bullet(ordinal(item.Num, at), item.Checkbox, item.Checked), " "))
					d.blocks(item.Blocks, indent+"  ")
				})
			}
			at += step
		}
	case *tg.PageBlockTable:
		as("bold", block.Title)
		for _, row := range block.Rows {
			d.within("row", func(*RichBlock) {
				d.line(indent, func() {
					for i, cell := range row.Cells {
						if i > 0 {
							d.put(" | ")
						}
						d.within("cell", func(own *RichBlock) {
							own.Header, own.Colspan, own.Rowspan = cell.Header, cell.Colspan, cell.Rowspan
							d.rich(cell.Text)
						})
					}
				})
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
		own.URL = block.URL
		d.holds(own, photoPart(d.photos[block.PhotoID], d.where), "image")
		caption(block.Caption)
	case *tg.PageBlockVideo:
		d.holds(own, documentPart(d.documents[block.VideoID], d.where), "video")
		caption(block.Caption)
	case *tg.PageBlockAudio:
		d.holds(own, documentPart(d.documents[block.AudioID], d.where), "audio")
		caption(block.Caption)
	case *tg.PageBlockDocument:
		d.holds(own, documentPart(d.documents[block.DocumentID], d.where), "document")
		caption(block.Caption)
	case *tg.PageBlockMap:
		if own.Location = placeOf(block.Geo); own.Location != nil {
			put(fmt.Sprintf("%g, %g", own.Location.Latitude, own.Location.Longitude))
		}
		caption(block.Caption)
	case *tg.PageBlockEmbed:
		if own.URL = block.URL; own.URL != "" {
			link(own.URL, own.URL)
		} else { // a page of its own, which no text says
			own.Unread = true
			put("[embed]")
		}
		caption(block.Caption)
	case *tg.PageBlockEmbedPost:
		own.URL = block.URL
		link(cmp.Or(block.Author, block.URL), block.URL)
		d.blocks(block.Blocks, indent)
		caption(block.Caption)
	case *tg.PageBlockChannel:
		_, channel, _ := chatPeer(block.Channel)
		if channel.username != "" {
			own.URL = "https://t.me/" + channel.username
		}
		link(channel.name, own.URL)
	case *tg.PageBlockRelatedArticles:
		as("bold", block.Title)
		for _, article := range block.Articles {
			d.within("article", func(own *RichBlock) {
				own.URL = article.URL
				link(cmp.Or(article.Title, article.URL), article.URL)
				put(article.Description)
			})
		}
	case *tg.PageBlockButtonRow:
		d.line(indent, func() {
			for i, button := range block.Buttons {
				if i > 0 {
					d.put(" ")
				}
				d.button(button.Text, button.Type, d.rows)
			}
		})
		d.rows++
	default: // its name is said where it stands, and nothing of what it holds
		own.Unread = true
		put("[" + own.Type + "]")
	}
}

// item is a list's item.
func (d *richText) item(box, ticked bool, do func()) {
	d.within("item", func(own *RichBlock) {
		if box {
			own.Checked = &ticked
		}
		do()
	})
}

// holds makes a medium a block's own, to be fetched as a message's is. The document's
// first is the message's file too. One Telegram names and does not hand over has a file
// with no uri.
func (d *richText) holds(own *RichBlock, medium part, kind string) {
	if own.Kind = kind; medium.content.Type == "file" {
		own.Kind = medium.content.Kind
	}
	file := *medium.content.File
	own.File = &file
	d.media = append(d.media, medium.media...)
	if d.first == nil && len(medium.media) > 0 {
		d.first = &medium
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

// button puts a button's words where it stands, and offers it with the message's others.
func (d *richText) button(text tg.RichTextClass, class tg.InlineButtonTypeClass, row int) {
	start, had := d.text.Len(), len(d.choices.Links)
	at := d.units
	d.rich(text)
	d.choices.offer(d.text.String()[start:], class, row)
	if len(d.choices.Links) > had && d.units > at {
		if url := d.choices.Links[had].URL; url != "" {
			d.entities = append(d.entities, TextEntity{Type: "link", URL: url, Offset: at, Length: d.units - at})
		}
	}
}

func (d *richText) rich(class tg.RichTextClass) {
	under := func(entity TextEntity, text tg.RichTextClass) { d.marked(entity, func() { d.rich(text) }) }
	switch text := class.(type) {
	case *tg.TextPlain:
		d.put(clean(text.Text))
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
		under(TextEntity{Type: "mention", Address: userAddress(text.UserID)}, text.Text)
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
		under(TextEntity{Type: "subscript"}, text.Text)
	case *tg.TextSuperscript:
		under(TextEntity{Type: "superscript"}, text.Text)
	case *tg.TextMarked:
		under(TextEntity{Type: "marked"}, text.Text)
	case *tg.TextAnchor:
		d.rich(text.Text)
	case *tg.TextDiff:
		under(TextEntity{Type: "strike"}, text.OldText)
		d.rich(text.Text)
	case *tg.TextButton:
		d.button(text.Text, text.Type, d.rows)
		d.rows++
	case *tg.TextImage:
		d.within("image", func(own *RichBlock) { d.holds(own, documentPart(d.documents[text.DocumentID], d.where), "image") })
	case nil, *tg.TextEmpty:
	default:
		d.within(blockWord(class.TypeName(), "text"), func(own *RichBlock) {
			own.Unread = true
			d.put("[" + own.Type + "]")
		})
	}
}
