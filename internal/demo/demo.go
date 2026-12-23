// Package demo wraps the simulator for the browser. It runs the same Raft,
// transaction and SQL code as a real node, and describes the result as plain
// data for the page to draw. The page itself contains no database logic.
package demo

import (
	"fmt"
	"slices"
	"time"

	"github.com/Diptyajeet/tiny-distributed-db/internal/mvcc"
	"github.com/Diptyajeet/tiny-distributed-db/internal/raft"
	"github.com/Diptyajeet/tiny-distributed-db/internal/sim"
)

const (
	nodes     = 5
	logTail   = 12
	maxEvents = 60
)

// Action is one thing the visitor did. Actions and a seed fully determine a
// run, which is what makes replay possible.
type Action struct {
	At   time.Duration `json:"at"`
	Kind string        `json:"kind"` // kill, restart, side, split, heal, sql, scenario or next
	Node uint64        `json:"node,omitempty"`
	Who  string        `json:"who,omitempty"`  // sql: session A or B
	Text string        `json:"text,omitempty"` // sql: statements; scenario: its name
}

type Demo struct {
	Seed     int64
	c        *sim.Cluster
	sessions []*session
	done     []Action // what happened so far
	script   []Action // what a replay still has to do

	msgs   []Message
	lost   []Lost
	nextID int
	events []Event
	last   [nodes]view
	south  [nodes]bool

	scenario *scenario
	step     int
	ready    bool // the current step has reached its goal
	old      uint64
	trigger  func() bool // runs after every event until it returns true
}

type view struct {
	up   bool
	role raft.Role
	term uint64
}

func New(seed int64) *Demo {
	d := &Demo{Seed: seed}
	d.boot()
	return d
}

func (d *Demo) boot() {
	*d = Demo{Seed: d.Seed, done: d.done, script: d.script}
	// Slower than a real network, so that the eye can follow it.
	d.c = sim.New(sim.Config{Seed: d.Seed, Nodes: nodes, NoChecks: true, KeepEntries: 40, ElectionTicks: 25, HeartbeatTicks: 5,
		Net: sim.Network{MinDelay: 30 * time.Millisecond, MaxDelay: 70 * time.Millisecond}})
	d.c.OnSend = func(m raft.Message, arrives time.Duration) {
		d.nextID++
		d.msgs = append(d.msgs, Message{ID: d.nextID, From: m.From, To: m.To, Type: m.Type.String(), Reject: m.Reject,
			Entries: len(m.Entries), Sent: ms(d.c.Now()), Arrives: ms(arrives), at: arrives})
	}
	d.c.OnDrop = func(m raft.Message) {
		d.nextID++
		d.lost = append(d.lost, Lost{ID: d.nextID, From: m.From, To: m.To, Type: m.Type.String(), At: ms(d.c.Now()), at: d.c.Now()})
	}
	for i := range d.last {
		d.last[i].up = true
	}
	d.sessions = []*session{newSession(d, "A"), newSession(d, "B")}
}

// Replay starts over and repeats every action at the moment it first happened.
func (d *Demo) Replay() *Demo {
	r := &Demo{Seed: d.Seed, script: append(slices.Clone(d.done), d.script...)}
	r.boot()
	return r
}

// Replaying reports whether recorded actions remain.
func (d *Demo) Replaying() bool { return len(d.script) > 0 }

// Advance moves the virtual clock forward.
func (d *Demo) Advance(dt time.Duration) error {
	end := d.c.Now() + dt
	for len(d.script) > 0 && d.script[0].At <= end {
		a := d.script[0]
		d.script = d.script[1:]
		d.run(a.At)
		if err := d.apply(a); err != nil {
			return err
		}
	}
	d.run(end)
	return d.c.Err
}

func (d *Demo) run(end time.Duration) {
	d.c.RunUntil(end-d.c.Now(), func() bool { d.observe(); return false })
	d.c.Run(end - d.c.Now()) // nothing is left to run, but the clock must arrive
}

// Step moves to the moment the next message arrives, and by at least 1 ms so
// that the clock on the page visibly moves.
func (d *Demo) Step() error {
	next := d.c.Now() + 50*time.Millisecond
	for _, m := range d.msgs {
		if m.at > d.c.Now() {
			next = min(next, m.at)
		}
	}
	return d.Advance(max(next-d.c.Now(), time.Millisecond))
}

// Act performs a visitor's action now. Taking over ends a replay.
func (d *Demo) Act(a Action) error {
	a.At = d.c.Now()
	d.script = nil
	return d.apply(a)
}

func (d *Demo) apply(a Action) error {
	if a.Kind == "scenario" {
		i := slices.IndexFunc(scenarios, func(s *scenario) bool { return s.name == a.Text })
		if i < 0 {
			return fmt.Errorf("no scenario %q", a.Text)
		}
		d.done = []Action{{Kind: "scenario", Text: a.Text}}
		d.boot()
		d.scenario = scenarios[i]
		d.enter()
		return nil
	}
	if (a.Kind == "kill" || a.Kind == "restart" || a.Kind == "side") && (a.Node < 1 || a.Node > nodes) {
		return fmt.Errorf("no node %d", a.Node)
	}
	switch a.Kind {
	case "kill":
		d.kill(a.Node)
	case "restart":
		d.restart(a.Node)
	case "side":
		d.south[a.Node-1] = !d.south[a.Node-1]
		d.cut()
	case "split":
		d.split()
	case "heal":
		d.heal()
	case "sql":
		i := slices.IndexFunc(d.sessions, func(s *session) bool { return s.name == a.Who })
		if i < 0 {
			return fmt.Errorf("no session %q", a.Who)
		}
		d.sessions[i].enter(a.Text)
	case "next":
		if d.scenario == nil || !d.ready || d.step+1 >= len(d.scenario.steps) {
			return nil
		}
		d.step++
		d.enter()
	default:
		return fmt.Errorf("unknown action %q", a.Kind)
	}
	d.done = append(d.done, a)
	d.observe()
	return nil
}

func (d *Demo) kill(id uint64) {
	d.c.Crash(d.c.Nodes[id-1])
	d.observe()
}

func (d *Demo) restart(id uint64) {
	d.c.Restart(d.c.Nodes[id-1])
	d.observe()
}

func (d *Demo) heal() {
	d.south = [nodes]bool{}
	d.cut()
}

// split isolates the leader and one follower from the other three.
func (d *Demo) split() {
	d.south = [nodes]bool{}
	at := uint64(1)
	if l := d.c.Leader(); l != nil {
		at = l.ID
	}
	d.south[at-1], d.south[at%nodes] = true, true
	d.cut()
}

func (d *Demo) cut() {
	var a, b []uint64
	for i, other := range d.south {
		if other {
			b = append(b, uint64(i+1))
		} else {
			a = append(a, uint64(i+1))
		}
	}
	if len(a) == 0 || len(b) == 0 {
		d.c.Heal()
		d.event("net", "The network is whole: every node can reach every other")
		return
	}
	d.c.Partition(a, b)
	d.event("net", "The network is split: %v cannot reach %v", a, b)
}

func (d *Demo) event(kind, format string, args ...any) {
	d.nextID++
	d.events = append(d.events, Event{d.nextID, ms(d.c.Now()), kind, fmt.Sprintf(format, args...)})
	if len(d.events) > maxEvents {
		d.events = slices.Delete(d.events, 0, len(d.events)-maxEvents)
	}
}

// observe runs after every simulated event. It must depend only on the
// cluster's state, or a replay would diverge.
func (d *Demo) observe() {
	for i, n := range d.c.Nodes {
		v, was := view{up: n.Up()}, d.last[i]
		if v.up {
			s := n.R.Status()
			v.role, v.term = s.Role, s.Term
		}
		if v == was {
			continue
		}
		d.last[i] = v
		switch {
		case was.up && !v.up:
			d.event("down", "Node %d lost power", n.ID)
		case !was.up && v.up:
			d.event("up", "Node %d restarted and recovered its log from disk", n.ID)
		case v.role == raft.Leader && was.role != raft.Leader:
			d.event("leader", "Node %d won the election and leads term %d", n.ID, v.term)
		case v.role == raft.Candidate && was.role != raft.Candidate:
			d.event("vote", "Node %d asks for votes in term %d", n.ID, v.term)
		case was.role == raft.Leader && v.role != raft.Leader:
			d.event("vote", "Node %d stopped leading", n.ID)
		}
	}
	if t := d.trigger; t != nil {
		d.trigger = nil // t may crash a node, which leads back here
		if !t() {
			d.trigger = t
		}
	}
	if d.scenario != nil && !d.ready {
		d.ready = d.trigger == nil && d.scenario.steps[d.step].until(d)
	}
}

func (d *Demo) enter() {
	d.ready = false
	d.scenario.steps[d.step].do(d)
	d.observe()
}

func ms(t time.Duration) float64 { return float64(t.Microseconds()) / 1000 }

// State is everything the page draws.
type State struct {
	Now       float64   `json:"now"` // virtual milliseconds
	Seed      int64     `json:"seed,string"`
	Nodes     []Node    `json:"nodes"`
	Messages  []Message `json:"messages"`
	Lost      []Lost    `json:"lost"`
	Events    []Event   `json:"events"`
	Sessions  []Session `json:"sessions"`
	Split     bool      `json:"split"`
	Replaying bool      `json:"replaying"`
	Guide     *Guide    `json:"guide"`
}

type Node struct {
	ID      uint64  `json:"id"`
	Up      bool    `json:"up"`
	South   bool    `json:"south"`
	Role    string  `json:"role"`
	Term    uint64  `json:"term"`
	Last    uint64  `json:"last"`
	Commit  uint64  `json:"commit"`
	Applied uint64  `json:"applied"`
	Log     []Entry `json:"log"` // the newest entries
}

type Entry struct {
	Index     uint64 `json:"index"`
	Term      uint64 `json:"term"`
	Kind      string `json:"kind"`
	Committed bool   `json:"committed"`
}

type Message struct {
	ID      int     `json:"id"`
	From    uint64  `json:"from"`
	To      uint64  `json:"to"`
	Type    string  `json:"type"`
	Reject  bool    `json:"reject"`
	Entries int     `json:"entries"`
	Sent    float64 `json:"sent"`
	Arrives float64 `json:"arrives"`
	at      time.Duration
}

type Lost struct {
	ID   int     `json:"id"`
	From uint64  `json:"from"`
	To   uint64  `json:"to"`
	Type string  `json:"type"`
	At   float64 `json:"at"`
	at   time.Duration
}

type Event struct {
	ID   int     `json:"id"`
	At   float64 `json:"at"`
	Kind string  `json:"kind"`
	Text string  `json:"text"`
}

type Guide struct {
	Name  string `json:"name"`
	Title string `json:"title"`
	Step  int    `json:"step"`
	Steps int    `json:"steps"`
	Text  string `json:"text"`
	Then  string `json:"then"` // set once the step has reached its goal
	Ready bool   `json:"ready"`
}

func (d *Demo) State() *State {
	now := d.c.Now()
	d.msgs = slices.DeleteFunc(d.msgs, func(m Message) bool { return m.at <= now })
	d.lost = slices.DeleteFunc(d.lost, func(l Lost) bool { return l.at < now-150*time.Millisecond })
	// The empty slices matter: a nil slice would reach the page as null.
	s := &State{Now: ms(now), Seed: d.Seed, Messages: append([]Message{}, d.msgs...), Lost: append([]Lost{}, d.lost...),
		Events: append([]Event{}, d.events...), Replaying: d.Replaying()}
	for i, n := range d.c.Nodes {
		v := Node{ID: n.ID, Up: n.Up(), South: d.south[i], Role: "down", Log: []Entry{}}
		s.Split = s.Split || v.South
		if v.Up {
			st := n.R.Status()
			v.Role, v.Term, v.Last, v.Commit, v.Applied = st.Role.String(), st.Term, st.Last, st.Commit, st.Applied
			es := n.R.Entries()
			for _, e := range es[max(0, len(es)-logTail):] {
				v.Log = append(v.Log, Entry{e.Index, e.Term, mvcc.Describe(e.Data), e.Index <= st.Commit})
			}
		}
		s.Nodes = append(s.Nodes, v)
	}
	for _, x := range d.sessions {
		s.Sessions = append(s.Sessions, x.state())
	}
	if d.scenario != nil {
		st := d.scenario.steps[d.step]
		s.Guide = &Guide{Name: d.scenario.name, Title: d.scenario.title, Step: d.step + 1, Steps: len(d.scenario.steps), Text: st.text, Ready: d.ready}
		if d.ready {
			s.Guide.Then = st.then
		}
	}
	return s
}
