package sql

import (
	"fmt"
	"slices"
	"strings"

	"github.com/Diptyajeet/tiny-distributed-db/internal/mvcc"
)

// access is how one table is read: through an index, an equality on its first
// columns, and optionally a range on the next one.
type access struct {
	ix     *Index
	eq     []node
	lo, hi *limit
	desc   []string // conditions satisfied by the index, for EXPLAIN
}

type limit struct {
	n    node
	incl bool
}

func (a *access) point() bool { return a.ix.Unique && len(a.eq) == len(a.ix.Columns) }
func (a *access) full() bool  { return len(a.eq) == 0 && a.lo == nil && a.hi == nil }

// source is one table in a left-deep nested loop join.
type source struct {
	tab   *Table
	alias string
	start int // position of its first column in the joined row
	left  bool
	acc   access
	on    []cond // decides whether a row matches, for LEFT JOIN
	where []cond // applied after the join
	rows  [][]Value
	held  bool // rows is filled
}

type cond struct {
	src Expr
	n   node
}

func conjuncts(e Expr, out []Expr) []Expr {
	if b, ok := e.(*Binary); ok && b.Op == "AND" {
		return conjuncts(b.R, conjuncts(b.L, out))
	}
	if e == nil {
		return out
	}
	return append(out, e)
}

// condition compiles e and checks that it is a truth value.
func (s *scope) condition(e Expr, where string) (cond, error) {
	s.noAgg = where
	n, err := s.compile(e)
	if err == nil && n.typ != Bool && n.typ != Null {
		err = errAt(e.Pos(), "%s needs a BOOL condition, not %v", where, n.typ)
	}
	return cond{e, n}, err
}

// planSources opens the tables and decides how to read each one.
func planSources(tx *mvcc.Tx, from []TableRef, where Expr, args []Value, forWrite bool) (*scope, []*source, error) {
	s := &scope{args: args}
	var srcs []*source
	for _, r := range from {
		open := openTable
		if forWrite {
			open = openForWrite
		}
		t, err := open(tx, r.Name, r.Pos)
		if err != nil {
			return nil, nil, err
		}
		for _, o := range srcs {
			if strings.EqualFold(o.alias, r.Alias) {
				return nil, nil, errAt(r.Pos, "table name %q is used twice; give one an alias", r.Alias)
			}
		}
		srcs = append(srcs, &source{tab: t, alias: r.Alias, start: len(s.cols), left: r.Left})
		for _, c := range t.Columns {
			s.cols = append(s.cols, scopeCol{r.Alias, c.Name, c.Type})
		}
		// ON may refer to this table and the ones before it, so compile it
		// before later tables come into scope.
		for _, e := range conjuncts(r.On, nil) {
			c, err := s.condition(e, "ON")
			if err != nil {
				return nil, nil, err
			}
			srcs[len(srcs)-1].on = append(srcs[len(srcs)-1].on, c)
		}
	}
	for _, e := range conjuncts(where, nil) {
		c, err := s.condition(e, "WHERE")
		if err != nil {
			return nil, nil, err
		}
		if len(srcs) == 0 {
			srcs = append(srcs, &source{})
		}
		// Check each condition as soon as its last table has been joined.
		at := 0
		s.columns(e, func(i int) {
			for at+1 < len(srcs) && srcs[at+1].start <= i {
				at++
			}
		})
		srcs[at].where = append(srcs[at].where, c)
	}
	for _, src := range srcs {
		if src.tab == nil {
			continue
		}
		usable := src.on
		if !src.left { // WHERE on a LEFT JOIN's right side must see its NULLs
			usable = slices.Concat(src.on, src.where)
		}
		src.acc = chooseAccess(s, src, usable)
	}
	return s, srcs, nil
}

func (s *scope) columns(e Expr, fn func(int)) {
	walk(e, func(x Expr) {
		if c, ok := x.(*ColRef); ok {
			if i, err := s.resolve(c); err == nil {
				fn(i)
			}
		}
	})
}

// term is a condition of the form "column op value", where value depends only
// on constants and earlier tables.
type term struct {
	col int // position in the table
	op  string
	val node
	src Expr
}

var flipped = map[string]string{"=": "=", "<": ">", "<=": ">=", ">": "<", ">=": "<="}

func (s *scope) terms(src *source, conds []cond) (out []term) {
	add := func(col, val Expr, op string, whole Expr) {
		c, ok := col.(*ColRef)
		if !ok || op == "" {
			return
		}
		i, err := s.resolve(c)
		if err != nil || i < src.start || i >= src.start+len(src.tab.Columns) {
			return
		}
		early := true
		s.columns(val, func(j int) { early = early && j < src.start })
		if n, err := s.compile(val); err == nil && early {
			out = append(out, term{i - src.start, op, n, whole})
		}
	}
	for _, c := range conds {
		if b, ok := c.src.(*Binary); ok && flipped[b.Op] != "" {
			add(b.L, b.R, b.Op, b)
			add(b.R, b.L, flipped[b.Op], b)
		}
	}
	return out
}

// chooseAccess is rule based: there are no statistics. A lookup of one unique
// row wins, then the longest equality match, then a range, then a full scan of
// the primary key. Conditions are always checked again on each row, so an index
// choice can only affect speed.
func chooseAccess(s *scope, src *source, conds []cond) access {
	terms := s.terms(src, conds)
	best, bestScore := access{ix: src.tab.primary()}, 0
	for _, ix := range src.tab.Indexes {
		a, score := access{ix: ix}, 0
		for _, col := range ix.Columns {
			i := slices.IndexFunc(terms, func(t term) bool { return t.col == col && t.op == "=" })
			if i >= 0 {
				a.eq = append(a.eq, terms[i].val)
				a.desc = append(a.desc, bare(terms[i].src))
				score += 10
				continue
			}
			for _, t := range terms {
				if t.col != col {
					continue
				}
				switch {
				case (t.op == ">" || t.op == ">=") && a.lo == nil:
					a.lo = &limit{t.val, t.op == ">="}
				case (t.op == "<" || t.op == "<=") && a.hi == nil:
					a.hi = &limit{t.val, t.op == "<="}
				default:
					continue
				}
				a.desc = append(a.desc, bare(t.src))
				score += 3
			}
			break
		}
		if a.point() {
			score += 1000
		}
		if score > 0 && ix.ID == 0 {
			score++ // on a tie, avoid the extra lookup of each row
		}
		if score > bestScore {
			best, bestScore = a, score
		}
	}
	return best
}

// span turns the access path into a key range for one outer row. It reports
// false if no row can match. exact means the start is one complete key.
func (a *access) span(t *Table, outer []Value) (sp mvcc.Span, exact, ok bool, err error) {
	key := indexPrefix(t, a.ix)
	for i, n := range a.eq {
		v, err := n.eval(outer)
		if err != nil {
			return sp, false, false, err
		}
		v, fits := convert(v, t.Columns[a.ix.Columns[i]].Type)
		if v.IsNull() || !fits {
			return sp, false, false, nil // nothing equals NULL, or 1.5 in an INT column
		}
		key = encodeKey(key, v)
	}
	if a.point() {
		return mvcc.Span{Start: key}, true, true, nil
	}
	sp = mvcc.Span{Start: key, End: prefixEnd(key)}
	if a.lo == nil && a.hi == nil {
		return sp, false, true, nil
	}
	typ := t.Columns[a.ix.Columns[len(a.eq)]].Type
	sp.Start = append(slices.Clone(key), tagNull+1) // a range never matches NULL
	for i, l := range []*limit{a.lo, a.hi} {
		if l == nil {
			continue
		}
		v, err := l.n.eval(outer)
		if err != nil {
			return sp, false, false, err
		}
		if v.IsNull() {
			return sp, false, false, nil
		}
		v, fits := convert(v, typ)
		if !fits {
			continue // for example id < 2.5: leave it to the row check
		}
		k := encodeKey(slices.Clone(key), v)
		if (i == 0) != l.incl { // skip past, or include, every entry for v
			k = prefixEnd(k)
		}
		if i == 0 {
			sp.Start = k
		} else {
			sp.End = k
		}
	}
	return sp, false, string(sp.Start) < string(sp.End), nil
}

// scan calls fn for each row the access path yields.
func (src *source) scan(tx *mvcc.Tx, outer []Value, fn func(row []Value) error) error {
	t, a := src.tab, &src.acc
	sp, exact, ok, err := a.span(t, outer)
	if err != nil || !ok {
		return err
	}
	row := make([]Value, len(t.Columns))
	visit := func(v []byte) error {
		if a.ix.ID != 0 { // an index entry holds the primary key
			pk := v
			var found bool
			if v, found, err = tx.Get(pk); err != nil {
				return err
			} else if !found {
				return fmt.Errorf("%w: index %s points to a missing row", errEncoding, a.ix.Name)
			}
		}
		if err := decodeRow(v, row); err != nil {
			return err
		}
		return fn(row)
	}
	if exact {
		v, found, err := tx.Get(sp.Start)
		if err != nil || !found {
			return err
		}
		return visit(v)
	}
	return tx.Scan(sp.Start, sp.End, func(_, v []byte) (bool, error) { return true, visit(v) })
}

func all(conds []cond, row []Value) (bool, error) {
	for _, c := range conds {
		if v, err := c.n.eval(row); err != nil || v.IsNull() || !v.B {
			return false, err
		}
	}
	return true, nil
}

// join runs nested loops from source i on. row is shared and overwritten.
func join(tx *mvcc.Tx, srcs []*source, i int, row []Value, emit func([]Value) error) error {
	if i == len(srcs) {
		return emit(row)
	}
	src := srcs[i]
	finish := func() error {
		if ok, err := all(src.where, row); err != nil || !ok {
			return err
		}
		return join(tx, srcs, i+1, row, emit)
	}
	if src.tab == nil { // SELECT without FROM
		return finish()
	}
	mine := row[src.start : src.start+len(src.tab.Columns)]
	matched := false
	visit := func(r []Value) error {
		copy(mine, r)
		if ok, err := all(src.on, row); err != nil || !ok {
			return err
		}
		matched = true
		return finish()
	}
	var err error
	if i > 0 && src.acc.full() { // read an unindexed inner table only once
		if !src.held {
			src.held = true
			err = src.scan(tx, row, func(r []Value) error {
				src.rows = append(src.rows, slices.Clone(r))
				return nil
			})
		}
		for _, r := range src.rows {
			if err == nil {
				err = visit(r)
			}
		}
	} else {
		err = src.scan(tx, row, visit)
	}
	if err != nil || matched || !src.left {
		return err
	}
	clear(mine)
	return finish()
}

func (src *source) explain(first bool) (lines []string) {
	if src.tab == nil {
		return []string{"Constant row"}
	}
	a := &src.acc
	name := src.tab.Name
	if !strings.EqualFold(src.alias, name) {
		name += " AS " + src.alias
	}
	head := ""
	if !first {
		head = "Nested loop join: "
		if src.left {
			head = "Nested loop left join: "
		}
	}
	by := strings.Join(a.desc, " AND ")
	switch {
	case a.full():
		head += "Full scan of " + name
	case a.point():
		head += fmt.Sprintf("Index lookup on %s using %s (%s)", name, a.ix.Name, by)
	default:
		head += fmt.Sprintf("Range scan on %s using %s (%s)", name, a.ix.Name, by)
	}
	lines = append(lines, head)
	list := func(label string, cs []cond) {
		var s []string
		for _, c := range cs {
			if d := bare(c.src); !slices.Contains(a.desc, d) {
				s = append(s, d)
			}
		}
		if len(s) > 0 {
			lines = append(lines, "  "+label+": "+strings.Join(s, " AND "))
		}
	}
	list("Match", src.on)
	list("Filter", src.where)
	return lines
}
