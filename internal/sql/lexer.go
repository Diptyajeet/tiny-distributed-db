package sql

import (
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Pos is a place in the source text, counted from 1.
type Pos struct{ Line, Col int }

// Error is a problem with the statement itself.
type Error struct {
	Pos Pos
	Msg string
}

func (e *Error) Error() string {
	if e.Pos.Line == 0 {
		return e.Msg
	}
	return fmt.Sprintf("line %d, column %d: %s", e.Pos.Line, e.Pos.Col, e.Msg)
}

func errAt(p Pos, format string, args ...any) *Error { return &Error{p, fmt.Sprintf(format, args...)} }

type tokenKind uint8

const (
	tokEOF    tokenKind = iota
	tokWord             // keyword or bare identifier; text is as written
	tokQuoted           // "identifier"
	tokNumber
	tokString
	tokSymbol
)

type token struct {
	kind tokenKind
	text string
	up   string // upper-cased text of a word
	pos  Pos
}

func (t token) String() string {
	switch t.kind {
	case tokEOF:
		return "end of input"
	case tokString:
		return "string '" + t.text + "'"
	}
	return `"` + t.text + `"`
}

type lexer struct {
	src string
	pos Pos
}

func (l *lexer) advance(n int) string {
	s := l.src[:n]
	l.src = l.src[n:]
	for _, r := range s {
		if r == '\n' {
			l.pos = Pos{l.pos.Line + 1, 1}
		} else {
			l.pos.Col++
		}
	}
	return s
}

func isDigit(c byte) bool     { return c >= '0' && c <= '9' }
func isWordStart(r rune) bool { return r == '_' || unicode.IsLetter(r) }

func (l *lexer) skipSpace() error {
	for l.src != "" {
		r, n := utf8.DecodeRuneInString(l.src)
		switch {
		case unicode.IsSpace(r):
			l.advance(n)
		case strings.HasPrefix(l.src, "--"):
			i := strings.IndexByte(l.src, '\n')
			if i < 0 {
				i = len(l.src)
			}
			l.advance(i)
		case strings.HasPrefix(l.src, "/*"):
			i := strings.Index(l.src[2:], "*/")
			if i < 0 {
				return errAt(l.pos, "comment is never closed with */")
			}
			l.advance(i + 4)
		default:
			return nil
		}
	}
	return nil
}

func (l *lexer) next() (token, error) {
	if err := l.skipSpace(); err != nil {
		return token{}, err
	}
	t := token{pos: l.pos}
	if l.src == "" {
		return t, nil
	}
	r, size := utf8.DecodeRuneInString(l.src)
	c := l.src[0]
	switch {
	case r == utf8.RuneError && size == 1:
		return t, errAt(l.pos, "input is not valid UTF-8")
	case isWordStart(r):
		n := strings.IndexFunc(l.src, func(r rune) bool { return !isWordStart(r) && !unicode.IsDigit(r) })
		if n < 0 {
			n = len(l.src)
		}
		t.kind, t.text = tokWord, l.advance(n)
		t.up = strings.ToUpper(t.text)
	case isDigit(c) || c == '.' && len(l.src) > 1 && isDigit(l.src[1]):
		return l.number()
	case c == '\'' || c == '"':
		var b strings.Builder
		rest := l.src[1:]
		n := 1
		for {
			i := strings.IndexByte(rest, c)
			if i < 0 {
				if c == '"' {
					return t, errAt(l.pos, `quoted name is never closed with "`)
				}
				return t, errAt(l.pos, "string is never closed with '")
			}
			b.WriteString(rest[:i])
			rest, n = rest[i+1:], n+i+1
			if rest == "" || rest[0] != c {
				break
			}
			b.WriteByte(c) // a doubled quote stands for one
			rest, n = rest[1:], n+1
		}
		t.kind, t.text = tokString, b.String()
		if c == '"' {
			t.kind = tokQuoted
			if t.text == "" {
				return t, errAt(l.pos, "a quoted name cannot be empty")
			}
		}
		if !utf8.ValidString(t.text) {
			return t, errAt(l.pos, "input is not valid UTF-8")
		}
		l.advance(n)
	default:
		t.kind = tokSymbol
		for _, s := range []string{"<=", ">=", "<>", "!=", "||"} {
			if strings.HasPrefix(l.src, s) {
				t.text = l.advance(2)
				return t, nil
			}
		}
		if !strings.ContainsRune("()+-*/%=<>,.;?", r) {
			return t, errAt(l.pos, "unexpected character %q", r)
		}
		t.text = l.advance(1)
	}
	return t, nil
}

func (l *lexer) number() (token, error) {
	t := token{kind: tokNumber, pos: l.pos}
	s := l.src
	n := 0
	digits := func() {
		for n < len(s) && isDigit(s[n]) {
			n++
		}
	}
	digits()
	if n < len(s) && s[n] == '.' {
		n++
		digits()
	}
	if n < len(s) && (s[n] == 'e' || s[n] == 'E') {
		save := n
		n++
		if n < len(s) && (s[n] == '+' || s[n] == '-') {
			n++
		}
		if n == len(s) || !isDigit(s[n]) {
			n = save
		}
		digits()
	}
	if r, _ := utf8.DecodeRuneInString(s[n:]); isWordStart(r) {
		return t, errAt(t.pos, "a number cannot be followed directly by %q", r)
	}
	t.text = l.advance(n)
	return t, nil
}
