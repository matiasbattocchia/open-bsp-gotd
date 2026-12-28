package main

import (
	"bytes"
	"io"
	"strings"
)

// Postgres refuses a NUL in any text, a consumer's database as much as the bridge's, and
// Telegram may hand over one in anybody's words. What the bridge keeps in a column of its
// own has none from the start (clean). Everything else loses them where it leaves for a
// consumer, as on open-bsp-whatsmeow.

// clean is words as every store takes them: what is no UTF-8 is replaced, and a NUL is
// left out.
func clean(words string) string {
	return strings.ReplaceAll(strings.ToValidUTF8(words, "\uFFFD"), "\x00", "")
}

// jsonNUL takes a NUL out of what json.Marshal wrote. A backslash of the text's own is
// written as two, and is passed over so: what follows it is no escape.
var jsonNUL = strings.NewReplacer(`\\`, `\\`, `\u0000`, "")

// plainJSON is encoded, as json.Marshal wrote it, with no NUL in its texts.
func plainJSON(encoded []byte) []byte {
	if !bytes.Contains(encoded, []byte(`\u0000`)) {
		return encoded
	}
	return []byte(jsonNUL.Replace(string(encoded)))
}

// plainWriter has a json.Encoder, which writes a value whole, write plainJSON to w.
type plainWriter struct{ w io.Writer }

func (p plainWriter) Write(encoded []byte) (int, error) {
	if _, err := p.w.Write(plainJSON(encoded)); err != nil {
		return 0, err
	}
	return len(encoded), nil
}
