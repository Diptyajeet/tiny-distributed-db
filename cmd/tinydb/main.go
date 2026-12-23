// Command tinydb runs a tiny-distributed-db node and its client tools.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/Diptyajeet/tiny-distributed-db/internal/client"
	"github.com/Diptyajeet/tiny-distributed-db/internal/server"
)

// version is set by the release build.
var version = "dev"

const usage = `tinydb is a small distributed SQL database.

Usage:
  tinydb start  -config cluster.json -id N [-data DIR]   run one node
  tinydb sql    [-addr HOST:PORT,...] [-c SQL]           open a SQL shell
  tinydb status [-addr HOST:PORT,...]                    show every node
  tinydb bench  [-addr HOST:PORT,...] [-mode MODE]       measure a cluster
  tinydb version

Run "tinydb COMMAND -h" for a command's flags.
There is no authentication: never expose a node to an untrusted network.
`

func main() { os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr)) }

func run(args []string, in io.Reader, out, errw io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(errw, usage)
		return 2
	}
	cmds := map[string]func([]string, io.Reader, io.Writer) error{"start": start, "sql": shell, "status": status, "bench": bench}
	switch cmd := cmds[args[0]]; {
	case cmd != nil:
		if err := cmd(args[1:], in, out); err == flag.ErrHelp {
			return 0
		} else if err != nil {
			fmt.Fprintln(errw, "tinydb:", err)
			return 1
		}
	case args[0] == "version":
		fmt.Fprintln(out, "tinydb", version)
	case args[0] == "help" || args[0] == "-h" || args[0] == "--help":
		fmt.Fprint(out, usage)
	default:
		fmt.Fprintf(errw, "tinydb: unknown command %q\n\n%s", args[0], usage)
		return 2
	}
	return 0
}

func start(args []string, _ io.Reader, _ io.Writer) error {
	fs := flag.NewFlagSet("start", flag.ContinueOnError)
	config := fs.String("config", "cluster.json", "cluster membership file, the same on every node")
	id := fs.Uint64("id", 0, "this node's id in the config")
	data := fs.String("data", "", "data directory (default data/<id>)")
	raftAddr := fs.String("listen-raft", "", "override the address to listen on for other nodes")
	httpAddr := fs.String("listen-http", "", "override the address to listen on for clients")
	if err := fs.Parse(args); err != nil {
		return err
	}
	c, err := server.LoadCluster(*config)
	if err != nil {
		return err
	}
	if *id == 0 {
		return fmt.Errorf("start needs -id")
	}
	if *data == "" {
		*data = fmt.Sprintf("data/%d", *id)
	}
	n, err := server.Start(server.Config{ID: *id, Dir: *data, Cluster: c, ListenRaft: *raftAddr, ListenHTTP: *httpAddr, Version: version, Logf: log.Printf})
	if err != nil {
		return err
	}
	sig, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	select {
	case <-sig.Done():
		log.Printf("shutting down")
	case <-n.Done():
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return n.Shutdown(ctx)
}

const defaultAddrs = "127.0.0.1:8001,127.0.0.1:8002,127.0.0.1:8003"

func addrFlag(fs *flag.FlagSet) *string {
	return fs.String("addr", defaultAddrs, "HTTP addresses of one or more nodes")
}

func split(addrs string) (out []string) {
	for _, a := range strings.Split(addrs, ",") {
		if a = strings.TrimSpace(a); a != "" {
			out = append(out, a)
		}
	}
	return out
}

func status(args []string, _ io.Reader, out io.Writer) error {
	fs := flag.NewFlagSet("status", flag.ContinueOnError)
	addr := addrFlag(fs)
	if err := fs.Parse(args); err != nil {
		return err
	}
	ask := func(a string) (*server.Status, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		return client.Status(ctx, a)
	}
	// Any reachable node knows the whole membership.
	var nodes []server.Member
	var last error
	for _, a := range split(*addr) {
		s, err := ask(a)
		if err == nil {
			nodes = s.Nodes
			break
		}
		last = err
	}
	if nodes == nil {
		return fmt.Errorf("no node answered: %w", last)
	}
	fmt.Fprintf(out, "%-5s %-22s %-14s %6s %8s %8s %8s %10s\n", "node", "address", "role", "term", "log", "commit", "applied", "data")
	for _, m := range nodes {
		s, err := ask(m.HTTP)
		if err != nil {
			fmt.Fprintf(out, "%-5d %-22s %s\n", m.ID, m.HTTP, "unreachable")
			continue
		}
		fmt.Fprintf(out, "%-5d %-22s %-14s %6d %8d %8d %8d %8dKB\n", s.ID, m.HTTP, s.Role, s.Term, s.LastLog, s.Commit, s.Applied, s.Bytes/1024)
	}
	return nil
}
