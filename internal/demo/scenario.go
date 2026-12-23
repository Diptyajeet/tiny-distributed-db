package demo

// A scenario is a guided tour. Each step does something, then waits until the
// cluster itself reaches the goal. Nothing on screen is scripted beyond that.
type scenario struct {
	name, title string
	steps       []step
}

type step struct {
	text  string // shown at once
	do    func(*Demo)
	until func(*Demo) bool
	then  string // shown when until holds
}

func (d *Demo) a() *session { return d.sessions[0] }
func (d *Demo) b() *session { return d.sessions[1] }

// settled means that everyone is up to date with one leader.
func settled(d *Demo) bool {
	l := d.c.Leader()
	if l == nil || !d.a().idle() || !d.b().idle() {
		return false
	}
	want := l.R.Status()
	for _, n := range d.c.Nodes {
		if !n.Up() {
			continue
		}
		if s := n.R.Status(); s.Applied != want.Last || s.Term != want.Term {
			return false
		}
	}
	return true
}

func bothIdle(d *Demo) bool { return d.a().idle() && d.b().idle() }

// newLeader holds once a node other than the old leader leads a later term.
func newLeader(d *Demo) bool {
	l := d.c.Leader()
	return l != nil && l.ID != d.old
}

// whenProposed runs fn as soon as a node has an entry that is not committed.
func (d *Demo) whenProposed(id uint64, fn func()) {
	d.trigger = func() bool {
		n := d.c.Nodes[id-1]
		if n.Up() {
			if s := n.R.Status(); s.Last <= s.Commit {
				return false
			}
		}
		fn()
		return true
	}
}

var scenarios = []*scenario{
	{"crash", "Leader crash", []step{
		{
			text: "Five copies of the database start with empty disks. They elect a leader, and session A creates a table and adds a row. The leader copies every write to the others and calls it committed once three of the five have it on disk.",
			do: func(d *Demo) {
				d.a().enter("CREATE TABLE notes (id INT PRIMARY KEY, body TEXT); INSERT INTO notes VALUES (1, 'before the crash');")
			},
			until: settled,
			then:  "All five logs hold the same entries. Next, the leader loses power halfway through a write.",
		},
		{
			text: "Session A sends another INSERT. As soon as the leader has written it to its own log, the leader dies. The client gets no answer, so it cannot tell whether its row was saved.",
			do: func(d *Demo) {
				d.old = d.c.Leader().ID
				d.a().cl.Use(d.old)
				d.a().enter("INSERT INTO notes VALUES (2, 'during the crash');")
				d.whenProposed(d.old, func() { d.kill(d.old) })
			},
			until: newLeader,
			then:  "The other nodes stopped hearing heartbeats, and one of them won an election in a new term. A node only gets votes if its log is at least as complete as the voter's, so no committed write can be lost.",
		},
		{
			text:  "The client asks again and sends the same request number. If the first attempt survived in the new leader's log, the database returns that result. If not, it runs the INSERT now. Either way the row is added exactly once.",
			do:    func(*Demo) {},
			until: bothIdle,
			then:  "The write is confirmed, and four nodes are enough to keep going.",
		},
		{
			text:  "The dead node restarts. It recovers its term, vote and log from its simulated disk, and rejoins as a follower.",
			do:    func(d *Demo) { d.restart(d.old) },
			until: settled,
			then:  "The leader sent it the entries that it missed.",
		},
		{
			text:  "Finally, session B reads the table. The leader first checks with a majority that it still leads, so the answer cannot be out of date.",
			do:    func(d *Demo) { d.b().enter("SELECT * FROM notes ORDER BY id;") },
			until: bothIdle,
			then:  "Both rows are there, once each. That is the end of this tour. The cluster is still running, so try your own SQL.",
		},
	}},
	{"split", "Network split", []step{
		{
			text: "The cluster elects a leader, and session A creates a table with one row.",
			do: func(d *Demo) {
				d.a().enter("CREATE TABLE notes (id INT PRIMARY KEY, body TEXT); INSERT INTO notes VALUES (1, 'before the split');")
			},
			until: settled,
			then:  "Next, the network breaks in two. The leader ends up on the smaller side.",
		},
		{
			text: "Session A sends an INSERT to the leader. Just as the leader writes it to its log, the network splits: the leader and one follower in the south, three nodes in the north.",
			do: func(d *Demo) {
				d.old = d.c.Leader().ID
				d.a().cl.Use(d.old)
				d.a().enter("INSERT INTO notes VALUES (2, 'sent to the smaller side');")
				d.whenProposed(d.old, d.split)
			},
			until: newLeader,
			then:  "The north has three of the five nodes, so it elected a new leader in a later term. Look at the old leader's log: its newest entry is outlined, not filled in. Only two nodes can have it, so it can never be committed there.",
		},
		{
			text: "Session B writes to the larger side. Session A gave up waiting, and asks the larger side with the same request number.",
			do: func(d *Demo) {
				d.b().cl.Use(d.c.Leader().ID)
				d.b().enter("INSERT INTO notes VALUES (3, 'sent to the larger side');")
			},
			until: bothIdle,
			then:  "Both writes are committed by the three nodes in the north.",
		},
		{
			text:  "What does the smaller side say? Session B asks the old leader directly, once.",
			do:    func(d *Demo) { d.b().ask(d.old, "SELECT * FROM notes ORDER BY id") },
			until: bothIdle,
			then:  "It refuses. It cannot reach a majority, so it knows that its data may be out of date. An error is better than a wrong answer.",
		},
		{
			text:  "The network heals.",
			do:    func(d *Demo) { d.heal() },
			until: settled,
			then:  "The old leader saw the later term and became a follower. Its leftover entry was overwritten by the real history, and all five logs match again.",
		},
		{
			text:  "Session B reads the table.",
			do:    func(d *Demo) { d.b().cl.Use(d.c.Leader().ID); d.b().enter("SELECT * FROM notes ORDER BY id;") },
			until: bothIdle,
			then:  "All three rows are there, once each. That is the end of this tour. The cluster is still running, so try your own SQL.",
		},
	}},
	{"conflict", "Write conflict", []step{
		{
			text: "One concert ticket is left. Session A sets up the table.",
			do: func(d *Demo) {
				d.a().enter("CREATE TABLE stock (item TEXT PRIMARY KEY, qty INT); INSERT INTO stock VALUES ('ticket', 1);")
			},
			until: settled,
			then:  "Next, two people try to buy that ticket at the same moment.",
		},
		{
			text: "Sessions A and B both open a transaction and look at the stock.",
			do: func(d *Demo) {
				for _, s := range d.sessions {
					s.enter("BEGIN; SELECT qty FROM stock WHERE item = 'ticket';")
				}
			},
			until: bothIdle,
			then:  "Each transaction reads from its own snapshot of the database. Both see one ticket.",
		},
		{
			text: "Both take the ticket. These changes stay private until COMMIT, so neither session can see the other's.",
			do: func(d *Demo) {
				for _, s := range d.sessions {
					s.enter("UPDATE stock SET qty = qty - 1 WHERE item = 'ticket'; SELECT qty FROM stock WHERE item = 'ticket';")
				}
			},
			until: bothIdle,
			then:  "Both sessions now believe that they have the last ticket.",
		},
		{
			text:  "Session A commits first.",
			do:    func(d *Demo) { d.a().enter("COMMIT;") },
			until: bothIdle,
			then:  "The ticket belongs to A.",
		},
		{
			text:  "Now session B commits. The row it changed is newer than the snapshot it read.",
			do:    func(d *Demo) { d.b().enter("COMMIT;") },
			until: bothIdle,
			then:  "The database rejects B with a conflict and discards its changes. The first to commit wins, and the ticket is not sold twice.",
		},
		{
			text:  "A conflict error means \"start again\". Session B looks at the stock again.",
			do:    func(d *Demo) { d.b().enter("SELECT qty FROM stock WHERE item = 'ticket';") },
			until: settled,
			then:  "No tickets are left, so B can tell the customer the truth. That is the end of this tour. The cluster is still running, so try your own SQL.",
		},
	}},
}
