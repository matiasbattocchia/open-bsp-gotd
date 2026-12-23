package main

import (
	"testing"
	"unicode/utf16"
)

// Each mark becomes the entity it draws, counted in the text left without it, and
// what only looks like a mark stays as it was written. Catches a file name or a sum
// losing its underscores and stars, and a style drawn a letter off after an emoji.
func TestMarkdownBecomesEntities(t *testing.T) {
	for _, c := range []struct {
		in, out string
		styles  string // the entities, as `type:the words it covers`, in order
	}{
		{"plain", "plain", ""},
		{"**bold** and *italic*", "bold and italic", "bold:bold italic:italic"},
		{"__bold__ and _italic_", "bold and italic", "bold:bold italic:italic"},
		{"***both***", "both", "bold:both italic:both"},
		{"~~gone~~", "gone", "strike:gone"},
		{"*a* *b* *c*", "a b c", "italic:a italic:b italic:c"},
		{"a_b_c.pdf 2*3*4 __init__.py", "a_b_c.pdf 2*3*4 init.py", "bold:init"},
		{"* not a list mark * nor this", "* not a list mark * nor this", ""},
		{"`a*b*c`", "a*b*c", "code:a*b*c"},
		{"```go\nx := *p\n```", "x := *p", "pre go:x := *p"},
		{"```\n**raw**\n```", "**raw**", "pre:**raw**"},
		{"[the *doc*](https://a.b/x_y_z)", "the doc", "link https://a.b/x_y_z:the doc italic:doc"},
		{"see https://a.b/x_y_z and _this_", "see https://a.b/x_y_z and this", "italic:this"},
		{"# Title\ntext", "Title\ntext", "bold:Title"},
		{"> one\n> two\nthree", "one\ntwo\nthree", "quote:one\ntwo"},
		{"👍🏽 **ok**", "👍🏽 ok", "bold:ok"},
		{"a > b", "a > b", ""},
		{"[no](javascript:x)", "[no](javascript:x)", ""},
		{"**\n**", "**\n**", ""},
	} {
		text, entities := fromMarkdown(c.in)
		if text != c.out {
			t.Errorf("%q reads %q, want %q", c.in, text, c.out)
		}
		units, styles := utf16.Encode([]rune(text)), ""
		for i, one := range entities {
			if i > 0 {
				styles += " "
			}
			styles += one.Type
			for _, more := range []string{one.Language, one.URL} {
				if more != "" {
					styles += " " + more
				}
			}
			styles += ":" + string(utf16.Decode(units[one.Offset:one.Offset+one.Length]))
		}
		if styles != c.styles {
			t.Errorf("%q is styled %q, want %q", c.in, styles, c.styles)
		}
	}
}

// A mention covers the token its name is written as, the longest name first, and
// none twice. Catches "@Ana María" half-claimed by "@Ana".
func TestAMentionCoversTheWholeName(t *testing.T) {
	text := "👋 @Ana María and @Ana"
	entities := nameMentions(text, nil, []Mention{{Name: "Ana", Address: "1"}, {Name: "@Ana María", Address: "2"}, {Name: "", Address: "3"}})
	if got := jsonOf(t, entities); got != `[{"type":"mention","offset":3,"length":10,"address":"2"},{"type":"mention","offset":18,"length":4,"address":"1"}]` {
		t.Errorf("mentions %s", got)
	}
}
