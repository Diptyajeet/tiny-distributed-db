package sql

import (
	"slices"
	"testing"
)

func TestSplit(t *testing.T) {
	got, rest := Split("a 'x;''y'; /* ; */ b;\n c -- ;\n d")
	if !slices.Equal(got, []string{"a 'x;''y'", "/* ; */ b"}) || rest != "\n c -- ;\n d" {
		t.Fatalf("%q %q", got, rest)
	}
	if got, rest := Split("select 'open;"); len(got) != 0 || rest != "select 'open;" {
		t.Fatalf("%q %q", got, rest)
	}
}
