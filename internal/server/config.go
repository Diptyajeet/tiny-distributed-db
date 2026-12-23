// Package server runs one real node: it connects the transaction engine to
// disks, clocks, TCP and HTTP.
package server

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"os"
	"slices"
	"time"
)

// Member is one node of the fixed cluster.
type Member struct {
	ID   uint64 `json:"id"`
	Raft string `json:"raft"` // address other nodes dial
	HTTP string `json:"http"` // address clients are sent to
}

// Cluster is the shared configuration file. Every node must use the same one.
type Cluster struct {
	Nodes []Member `json:"nodes"`
}

func LoadCluster(path string) (*Cluster, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	c := &Cluster{}
	if err := json.Unmarshal(b, c); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return c, c.validate()
}

func (c *Cluster) validate() error {
	seen := map[uint64]bool{}
	for _, m := range c.Nodes {
		switch {
		case m.ID == 0:
			return fmt.Errorf("cluster config: node ids start at 1")
		case seen[m.ID]:
			return fmt.Errorf("cluster config: node %d is listed twice", m.ID)
		case m.Raft == "" || m.HTTP == "":
			return fmt.Errorf("cluster config: node %d needs both raft and http addresses", m.ID)
		}
		seen[m.ID] = true
	}
	if len(c.Nodes) == 0 {
		return fmt.Errorf("cluster config: no nodes")
	}
	return nil
}

func (c *Cluster) member(id uint64) *Member {
	for i := range c.Nodes {
		if c.Nodes[i].ID == id {
			return &c.Nodes[i]
		}
	}
	return nil
}

func (c *Cluster) ids() (out []uint64) {
	for _, m := range c.Nodes {
		out = append(out, m.ID)
	}
	slices.Sort(out)
	return out
}

// fingerprint lets nodes refuse peers that were given different membership,
// which would allow two disjoint majorities.
func (c *Cluster) fingerprint() uint64 {
	h := fnv.New64a()
	fmt.Fprint(h, c.ids())
	return h.Sum64()
}

type Config struct {
	ID      uint64
	Dir     string
	Cluster *Cluster
	// Addresses to listen on, when they differ from the ones in Cluster.
	ListenRaft, ListenHTTP string

	Tick           time.Duration // default 50 ms; elections take 10 to 20 ticks
	RequestTimeout time.Duration // default 10 s
	TxnIdleTimeout time.Duration // default 60 s
	KeepEntries    uint64        // log entries kept after compaction
	Version        string
	Logf           func(format string, args ...any)
}

func (c *Config) defaults() error {
	if c.Cluster == nil || c.Cluster.member(c.ID) == nil {
		return fmt.Errorf("node %d is not in the cluster config", c.ID)
	}
	me := c.Cluster.member(c.ID)
	if c.ListenRaft == "" {
		c.ListenRaft = me.Raft
	}
	if c.ListenHTTP == "" {
		c.ListenHTTP = me.HTTP
	}
	for p, v := range map[*time.Duration]time.Duration{&c.Tick: 50 * time.Millisecond, &c.RequestTimeout: 10 * time.Second, &c.TxnIdleTimeout: time.Minute} {
		if *p == 0 {
			*p = v
		}
	}
	if c.Logf == nil {
		c.Logf = func(string, ...any) {}
	}
	return c.Cluster.validate()
}
