package demo

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func advance(t *testing.T, d *Demo, limit time.Duration, ok func(*State) bool) {
	t.Helper()
	for end := d.c.Now() + limit; d.c.Now() < end; {
		if err := d.Advance(16 * time.Millisecond); err != nil {
			t.Fatalf("seed %d: %v", d.Seed, err)
		}
		if ok(d.State()) {
			return
		}
	}
	b, _ := json.MarshalIndent(d.State(), "", " ")
	t.Fatalf("seed %d: nothing happened within %v:\n%s", d.Seed, limit, b)
}

func play(t *testing.T, name string, seed int64) *Demo {
	t.Helper()
	d := New(seed)
	if err := d.Act(Action{Kind: "scenario", Text: name}); err != nil {
		t.Fatal(err)
	}
	for {
		advance(t, d, 60*time.Second, func(s *State) bool { return s.Guide.Ready })
		if g := d.State().Guide; g.Step == g.Steps {
			return d
		}
		if err := d.Act(Action{Kind: "next"}); err != nil {
			t.Fatal(err)
		}
	}
}

// Every scenario must reach every goal, and end as its text claims, whatever
// the seed.
func TestScenarios(t *testing.T) {
	for _, sc := range []struct {
		name  string
		check func(t *testing.T, d *Demo, a, b []Line)
	}{
		{"crash", func(t *testing.T, d *Demo, a, b []Line) {
			if out := b[len(b)-1].Out; !strings.Contains(out, "before the crash") || strings.Count(out, "during the crash") != 1 || !strings.Contains(out, "(2 rows)") {
				t.Errorf("seed %d: %s", d.Seed, out)
			}
		}},
		{"split", func(t *testing.T, d *Demo, a, b []Line) {
			if out := b[len(b)-1].Out; strings.Count(out, "sent to the") != 2 || !strings.Contains(out, "(3 rows)") {
				t.Errorf("seed %d: %s", d.Seed, out)
			}
			if l := b[len(b)-2]; l.State != "error" || !strings.Contains(l.Out, "leader") {
				t.Errorf("seed %d: the smaller side answered %+v", d.Seed, l)
			}
			if a[len(a)-1].Tries == 0 {
				t.Errorf("seed %d: session A never had to retry", d.Seed)
			}
		}},
		{"conflict", func(t *testing.T, d *Demo, a, b []Line) {
			if l := a[len(a)-1]; l.State != "ok" {
				t.Errorf("seed %d: A: %+v", d.Seed, l)
			}
			if l := b[len(b)-2]; l.State != "error" || !strings.Contains(l.Out, "conflict") {
				t.Errorf("seed %d: B: %+v", d.Seed, l)
			}
			if out := b[len(b)-1].Out; !strings.Contains(out, "\n0\n") {
				t.Errorf("seed %d: B reads %q", d.Seed, out)
			}
		}},
	} {
		t.Run(sc.name, func(t *testing.T) {
			for seed := range int64(100) {
				d := play(t, sc.name, seed)
				s := d.State()
				for _, x := range s.Sessions {
					for _, l := range x.Lines {
						if l.State != "ok" && l.State != "error" {
							t.Errorf("seed %d: unfinished %+v", seed, l)
						}
					}
				}
				sc.check(t, d, s.Sessions[0].Lines, s.Sessions[1].Lines)
			}
		})
	}
}

// The text of the second step says the old leader is left with an entry that
// is not committed.
func TestSplitLeavesUncommittedEntry(t *testing.T) {
	for seed := range int64(50) {
		d := New(seed)
		d.Act(Action{Kind: "scenario", Text: "split"})
		advance(t, d, 60*time.Second, func(s *State) bool { return s.Guide.Ready })
		d.Act(Action{Kind: "next"})
		advance(t, d, 60*time.Second, func(s *State) bool { return s.Guide.Ready })
		s := d.State()
		log := s.Nodes[d.old-1].Log
		if e := log[len(log)-1]; e.Committed || !s.Split {
			t.Errorf("seed %d: newest entry of node %d is %+v", seed, d.old, e)
		}
	}
}

// A replay must match the original, even with different frame boundaries.
func TestReplay(t *testing.T) {
	d := New(7)
	at := func(ms int, a Action) {
		d.Advance(time.Duration(ms) * time.Millisecond)
		if err := d.Act(a); err != nil {
			t.Fatal(err)
		}
	}
	at(1003, Action{Kind: "sql", Who: "A", Text: "CREATE TABLE t (id INT PRIMARY KEY); INSERT INTO t VALUES (1)"})
	at(977, Action{Kind: "split"})
	at(1500, Action{Kind: "sql", Who: "B", Text: "INSERT INTO t VALUES (2); SELECT * FROM t"})
	at(20, Action{Kind: "kill", Node: 2})
	at(333, Action{Kind: "heal"})
	at(900, Action{Kind: "restart", Node: 2})
	at(1, Action{Kind: "side", Node: 5})
	for range 40 {
		d.Step()
	}
	d.Advance(3 * time.Second)
	want, _ := json.Marshal(d.State())
	r := d.Replay()
	total := d.c.Now()
	for r.c.Now() < total {
		r.Advance(min(17*time.Millisecond, total-r.c.Now()))
	}
	if got, _ := json.Marshal(r.State()); string(got) != string(want) {
		t.Fatalf("replay differs\n got %s\nwant %s", got, want)
	}
	if r.Replaying() {
		t.Fatal("actions left over")
	}
}

func TestBadInput(t *testing.T) {
	d := New(1)
	d.Advance(3 * time.Second)
	for _, a := range []Action{{Kind: "nope"}, {Kind: "kill", Node: 9}, {Kind: "sql", Who: "C"}, {Kind: "scenario", Text: "x"}} {
		if d.Act(a) == nil {
			t.Errorf("%+v was accepted", a)
		}
	}
	d.Act(Action{Kind: "sql", Who: "A", Text: "SELEC 1; SELECT 1"})
	d.Act(Action{Kind: "sql", Who: "A", Text: "COMMIT"})
	d.Act(Action{Kind: "sql", Who: "A", Text: "  "})
	d.Advance(time.Second)
	lines := d.State().Sessions[0].Lines
	if len(lines) != 2 || lines[0].State != "error" || lines[1].State != "error" {
		t.Fatalf("%+v", lines)
	}
}

// The page loops over every list, so none may be null, even at the start.
func TestStateHasNoNullLists(t *testing.T) {
	d := New(1)
	d.kill(3)
	b, _ := json.Marshal(d.State())
	if s := strings.Replace(string(b), `"guide":null`, "", 1); strings.Contains(s, "null") {
		t.Fatal(s)
	}
}
