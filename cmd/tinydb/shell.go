package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/Diptyajeet/tiny-distributed-db/internal/client"
	"github.com/Diptyajeet/tiny-distributed-db/internal/server"
	"github.com/Diptyajeet/tiny-distributed-db/internal/sql"
)

type session struct {
	c       *client.Client
	tx      *client.Tx
	timeout time.Duration
	out     io.Writer
}

func shell(args []string, in io.Reader, out io.Writer) error {
	fs := flag.NewFlagSet("sql", flag.ContinueOnError)
	addr := addrFlag(fs)
	command := fs.String("c", "", "run this SQL and exit")
	timeout := fs.Duration("timeout", 15*time.Second, "how long to keep retrying a statement")
	if err := fs.Parse(args); err != nil {
		return err
	}
	s := &session{c: client.New(split(*addr)...), timeout: *timeout, out: out}
	if *command != "" {
		return s.script(*command)
	}
	if f, ok := in.(*os.File); ok {
		if st, err := f.Stat(); err == nil && st.Mode()&os.ModeCharDevice != 0 {
			s.interactive(in)
			return nil
		}
	}
	b, err := io.ReadAll(in)
	if err != nil {
		return err
	}
	return s.script(string(b))
}

// script stops at the first error, rolling back any open transaction.
func (s *session) script(src string) error {
	stmts, rest := splitStatements(src)
	if strings.TrimSpace(rest) != "" {
		stmts = append(stmts, rest)
	}
	for _, st := range stmts {
		if err := s.run(context.Background(), st); err != nil {
			if s.tx != nil {
				s.tx.Rollback(context.Background())
			}
			return err
		}
	}
	if s.tx != nil {
		s.tx.Rollback(context.Background())
		return errors.New("the script ended inside a transaction, which was rolled back")
	}
	return nil
}

const shellHelp = `End each statement with a semicolon. Ctrl+C cancels a running statement.
  .tables   list tables        .help   show this text
  .quit     leave the shell
`

func (s *session) interactive(in io.Reader) {
	fmt.Fprint(s.out, "tinydb shell. Type .help for help.\n")
	r := bufio.NewReader(in)
	buf := ""
	for {
		prompt := "tinydb> "
		switch {
		case strings.TrimSpace(buf) != "":
			prompt = "   ...> "
		case s.tx != nil:
			prompt = "tinydb*> " // a transaction is open
		}
		fmt.Fprint(s.out, prompt)
		line, err := r.ReadString('\n')
		if err != nil {
			fmt.Fprintln(s.out)
			break
		}
		if strings.TrimSpace(buf) == "" {
			switch strings.TrimSpace(line) {
			case "":
				continue
			case ".quit", ".exit", "exit", "quit":
				line = ""
				err = io.EOF
			case ".help":
				fmt.Fprint(s.out, shellHelp)
				continue
			case ".tables":
				line = "SHOW TABLES;"
			}
			if err != nil {
				break
			}
		}
		var stmts []string
		stmts, buf = splitStatements(buf + line)
		for _, st := range stmts {
			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
			err := s.run(ctx, st)
			stop()
			if err != nil {
				s.explainError(st, err)
				break
			}
		}
	}
	if s.tx != nil {
		s.tx.Rollback(context.Background())
	}
}

// explainError points at the place in the source when it is known.
func (s *session) explainError(src string, err error) {
	var line, col int
	if n, _ := fmt.Sscanf(err.Error(), "line %d, column %d:", &line, &col); n == 2 {
		if lines := strings.Split(src, "\n"); line <= len(lines) {
			fmt.Fprintf(s.out, "  %s\n  %s^\n", strings.ReplaceAll(strings.TrimRight(lines[line-1], "\r"), "\t", " "), strings.Repeat(" ", col-1))
		}
	}
	fmt.Fprintf(s.out, "error: %v\n", err)
}

func (s *session) run(ctx context.Context, src string) error {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	st, err := sql.Parse(src) // locally first, for quick syntax errors
	if err != nil {
		return err
	}
	switch st.(type) {
	case *sql.Begin:
		if s.tx != nil {
			return errors.New("a transaction is already open")
		}
		if s.tx, err = s.c.Begin(ctx); err != nil {
			s.tx = nil
			return err
		}
		fmt.Fprintln(s.out, "transaction started")
		return nil
	case *sql.Commit, *sql.Rollback:
		if s.tx == nil {
			return errors.New("no transaction is open")
		}
		tx := s.tx
		s.tx = nil
		if _, ok := st.(*sql.Rollback); ok {
			tx.Rollback(ctx) // if this fails, the server discards it soon anyway
			fmt.Fprintln(s.out, "transaction rolled back")
			return nil
		}
		if err := tx.Commit(ctx); err != nil {
			return err
		}
		fmt.Fprintln(s.out, "transaction committed")
		return nil
	}
	var r *sql.Result
	if s.tx != nil {
		r, err = s.tx.Exec(ctx, src)
		var e *server.Error
		if errors.As(err, &e) && e.Retryable {
			s.tx = nil
			return fmt.Errorf("%w (the transaction is over)", err)
		}
	} else {
		r, err = s.c.Exec(ctx, src)
	}
	if err != nil {
		return err
	}
	fmt.Fprint(s.out, r.Format())
	return nil
}

// splitStatements cuts src at semicolons that are not inside quotes or
// comments, and returns what follows the last one.
func splitStatements(src string) (stmts []string, rest string) {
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
