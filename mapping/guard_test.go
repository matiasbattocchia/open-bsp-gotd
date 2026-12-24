package mapping

import (
	"go/parser"
	"go/token"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// allowed are the packages this module may import, its tests included: none of them can
// reach a network, or start a process that would. guard_test.go also reads the source.
var allowed = []string{
	"crypto/sha256", "encoding/hex", "errors", "fmt", "slices", "sort", "strconv", "strings", "testing", "time",
}

// This module computes and nothing else, so nothing in it, a test least of all, can call
// anywhere. Catches a file, new or old, that takes up a package which could.
func TestNothingHereReachesANetwork(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	read := 0
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), name, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatal(err)
		}
		read++
		for _, spec := range file.Imports {
			path, _ := strconv.Unquote(spec.Path.Value)
			source := name == "guard_test.go" && slices.Contains([]string{"go/parser", "go/token", "os"}, path)
			if !source && !slices.Contains(allowed, path) {
				t.Errorf("%s imports %s", name, path)
			}
		}
	}
	if read == 0 {
		t.Fatal("no source to read")
	}
}
