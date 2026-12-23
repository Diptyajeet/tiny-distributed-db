package sql

import "strings"

// Split cuts src at semicolons that are not inside quotes or comments, and
// returns what follows the last one.
func Split(src string) (stmts []string, rest string) {
	start := 0
	for i := 0; i < len(src); i++ {
		end := ""
		switch {
		case src[i] == '\'' || src[i] == '"':
			end = src[i : i+1]
		case strings.HasPrefix(src[i:], "--"):
			end = "\n"
		case strings.HasPrefix(src[i:], "/*"):
			end = "*/"
			i++
		case src[i] == ';':
			if st := src[start:i]; strings.TrimSpace(st) != "" {
				stmts = append(stmts, strings.TrimLeft(st, " \t\r\n"))
			}
			start = i + 1
		}
		if end != "" {
			n := strings.Index(src[i+1:], end)
			if n < 0 {
				break
			}
			i += n + len(end)
		}
	}
	return stmts, src[start:]
}
