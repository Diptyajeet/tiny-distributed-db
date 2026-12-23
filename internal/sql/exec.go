// Package sql parses, plans and runs SQL statements inside a transaction.
package sql

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/Diptyajeet/tiny-distributed-db/internal/mvcc"
)

// Result is a statement's outcome. Queries set Columns; other statements set
// Affected or Message.
type Result struct {
	Columns  []string
	Rows     [][]Value
	Affected int
	Message  string
}

var errStop = errors.New("enough rows")

// Run executes one statement. On error the caller must undo its writes.
func Run(tx *mvcc.Tx, st Stmt, args []Value) (*Result, error) {
	switch st := st.(type) {
	case *CreateTable:
		return createTable(tx, st)
	case *DropTable:
		return dropTable(tx, st)
	case *CreateIndex:
		return createIndex(tx, st)
	case *Insert:
		return runInsert(tx, st, args)
	case *Select:
		p, err := planSelect(tx, st, args)
		if err != nil {
			return nil, err
		}
		return p.run(tx)
	case *Update:
		p, err := planUpdate(tx, st, args)
		if err != nil {
			return nil, err
		}
		return p.run(tx)
	case *Delete:
		p, err := planDelete(tx, st, args)
		if err != nil {
			return nil, err
		}
		return p.run(tx)
	case *ShowTables:
		return showTables(tx)
	case *Explain:
		return explain(tx, st.Stmt, args)
	}
	return nil, &Error{Msg: "BEGIN, COMMIT and ROLLBACK are handled by the connection, not here"}
}

func store(v Value, c Column, pos Pos) (Value, error) {
	w, ok := convert(v, c.Type)
	if !ok {
		return v, errAt(pos, "column %s is %v and cannot hold %s", c.Name, c.Type, v.literal())
	}
	return w, nil
}

func runInsert(tx *mvcc.Tx, st *Insert, args []Value) (*Result, error) {
	t, err := openForWrite(tx, st.Table, st.Pos)
	if err != nil {
		return nil, err
	}
	cols := make([]int, len(t.Columns))
	for i := range cols {
		cols[i] = i
	}
	if st.Columns != nil {
		if cols, err = t.resolve(st.Columns, st.Pos); err != nil {
			return nil, err
		}
	}
	s := &scope{args: args, noAgg: "VALUES"}
	for _, exprs := range st.Rows {
		if len(exprs) != len(cols) {
			return nil, errAt(exprs[0].Pos(), "expected %d values but found %d", len(cols), len(exprs))
		}
		row := make([]Value, len(t.Columns))
		for i, e := range exprs {
			n, err := s.compile(e)
			if err != nil {
				return nil, err
			}
			v, err := n.eval(nil)
			if err != nil {
				return nil, err
			}
			if row[cols[i]], err = store(v, t.Columns[cols[i]], e.Pos()); err != nil {
				return nil, err
			}
		}
		if err := t.insertRow(tx, row); err != nil {
			return nil, err
		}
	}
	return &Result{Affected: len(st.Rows)}, nil
}

// mutation is a planned UPDATE or DELETE.
type mutation struct {
	src *source
	set []setter // nil for DELETE
}

type setter struct {
	col int
	n   node
	pos Pos
}

func planDelete(tx *mvcc.Tx, st *Delete, args []Value) (*mutation, error) {
	_, srcs, err := planSources(tx, []TableRef{{Name: st.Table, Alias: st.Table, Pos: st.Pos}}, st.Where, args, true)
	if err != nil {
		return nil, err
	}
	return &mutation{src: srcs[0]}, nil
}

func planUpdate(tx *mvcc.Tx, st *Update, args []Value) (*mutation, error) {
	s, srcs, err := planSources(tx, []TableRef{{Name: st.Table, Alias: st.Table, Pos: st.Pos}}, st.Where, args, true)
	if err != nil {
		return nil, err
	}
	m := &mutation{src: srcs[0]}
	s.noAgg = "SET"
	for _, a := range st.Set {
		cols, err := m.src.tab.resolve([]string{a.Column}, a.Pos)
		if err != nil {
			return nil, err
		}
		if slices.ContainsFunc(m.set, func(x setter) bool { return x.col == cols[0] }) {
			return nil, errAt(a.Pos, "column %q is assigned twice", a.Column)
		}
		n, err := s.compile(a.Expr)
		if err != nil {
			return nil, err
		}
		if c := m.src.tab.Columns[cols[0]]; !comparable(n.typ, c.Type) {
			return nil, errAt(a.Expr.Pos(), "column %s is %v and cannot hold %v", c.Name, c.Type, n.typ)
		}
		m.set = append(m.set, setter{cols[0], n, a.Expr.Pos()})
	}
	return m, nil
}

func (m *mutation) run(tx *mvcc.Tx) (*Result, error) {
	// Find every row before changing any, so that the scan cannot meet rows
	// this statement has already moved.
	t := m.src.tab
	var old [][]Value
	err := join(tx, []*source{m.src}, 0, make([]Value, len(t.Columns)), func(r []Value) error {
		old = append(old, slices.Clone(r))
		return nil
	})
	if err != nil {
		return nil, err
	}
	updated := make([][]Value, 0, len(old))
	for _, r := range old {
		row := slices.Clone(r)
		for _, a := range m.set {
			v, err := a.n.eval(r)
			if err != nil {
				return nil, err
			}
			if row[a.col], err = store(v, t.Columns[a.col], a.pos); err != nil {
				return nil, err
			}
		}
		updated = append(updated, row)
	}
	// Removing all the old rows first lets keys shift onto each other, as in
	// UPDATE t SET id = id + 1.
	for _, r := range old {
		t.deleteRow(tx, r)
	}
	if m.set != nil {
		for _, r := range updated {
			if err := t.insertRow(tx, r); err != nil {
				return nil, err
			}
		}
	}
	return &Result{Affected: len(old)}, nil
}

// query is a planned SELECT.
type query struct {
	srcs    []*source
	width   int
	group   *grouping // nil when there is no aggregation
	keys    []node
	having  *cond
	names   []string
	items   []node
	order   []orderKey
	sorted  bool // the access path already yields the requested order
	limit   int64
	offset  int64
	explain []string
}

type orderKey struct {
	n    node
	desc bool
}

func planSelect(tx *mvcc.Tx, st *Select, args []Value) (*query, error) {
	s, srcs, err := planSources(tx, st.From, st.Where, args, false)
	if err != nil {
		return nil, err
	}
	q := &query{srcs: srcs, width: len(s.cols), limit: -1}
	if len(srcs) == 0 {
		q.srcs = []*source{{}}
	}
	items, err := expandStars(s, st.Items, len(st.From) > 0)
	if err != nil {
		return nil, err
	}
	order := slices.Clone(st.OrderBy)
	for i, o := range order {
		if order[i].Expr, err = orderTarget(o.Expr, items); err != nil {
			return nil, err
		}
	}

	grouped := st.GroupBy != nil || st.Having != nil
	hasAgg := func(e Expr) {
		walk(e, func(x Expr) {
			if _, ok := x.(*Call); ok {
				grouped = true
			}
		})
	}
	for _, it := range items {
		hasAgg(it.Expr)
	}
	for _, o := range order {
		hasAgg(o.Expr)
	}
	if grouped {
		g := &grouping{}
		s.noAgg = "GROUP BY"
		for _, e := range st.GroupBy {
			c, isCol := e.(*ColRef)
			if isCol {
				_, err = s.resolve(c)
			}
			if !isCol || err != nil { // a real column wins over an alias
				if e, err = orderTarget(e, items); err != nil {
					return nil, err
				}
			}
			n, err := s.compile(e)
			if err != nil {
				return nil, err
			}
			g.keys, g.types = append(g.keys, s.identity(e)), append(g.types, n.typ)
			q.keys = append(q.keys, n)
		}
		q.group, s.group = g, g
	}
	for _, it := range items {
		n, err := s.compile(it.Expr)
		if err != nil {
			return nil, err
		}
		q.items = append(q.items, n)
		q.names = append(q.names, it.Alias)
	}
	if st.Having != nil {
		c, err := s.condition(st.Having, "HAVING")
		if err != nil {
			return nil, err
		}
		q.having = &c
	}
	for _, o := range order {
		n, err := s.compile(o.Expr)
		if err != nil {
			return nil, err
		}
		q.order = append(q.order, orderKey{n, o.Desc})
	}
	q.sorted = len(order) > 0 && !grouped && len(srcs) == 1 && indexOrder(s, srcs[0], order)
	for _, l := range []struct {
		e    Expr
		what string
		to   *int64
	}{{st.Limit, "LIMIT", &q.limit}, {st.Offset, "OFFSET", &q.offset}} {
		if l.e == nil {
			continue
		}
		n, err := (&scope{args: args, noAgg: l.what}).compile(l.e)
		if err != nil {
			return nil, err
		}
		v, err := n.eval(nil)
		if err != nil {
			return nil, err
		}
		if v.T != Int || v.I < 0 {
			return nil, errAt(l.e.Pos(), "%s needs a non-negative INT, not %s", l.what, v.literal())
		}
		*l.to = v.I
	}
	q.describe(st, order)
	return q, nil
}

func expandStars(s *scope, items []SelectItem, hasFrom bool) (out []SelectItem, err error) {
	for _, it := range items {
		if it.Expr != nil {
			if it.Alias == "" {
				it.Alias = bare(it.Expr)
				if c, ok := it.Expr.(*ColRef); ok {
					it.Alias = c.Name
				}
			}
			out = append(out, it)
			continue
		}
		if !hasFrom {
			return nil, errAt(it.Pos, "* needs a FROM clause")
		}
		n := len(out)
		for _, c := range s.cols {
			if it.Table == "" || strings.EqualFold(it.Table, c.table) {
				out = append(out, SelectItem{Expr: &ColRef{it.Pos, c.table, c.name}, Alias: c.name, Pos: it.Pos})
			}
		}
		if len(out) == n {
			return nil, errAt(it.Pos, "table %q is not in the FROM clause", it.Table)
		}
	}
	return out, nil
}

// orderTarget resolves the shorthand ORDER BY 2 and ORDER BY alias.
func orderTarget(e Expr, items []SelectItem) (Expr, error) {
	switch x := e.(type) {
	case *Literal:
		if x.Val.T == Int {
			if x.Val.I < 1 || x.Val.I > int64(len(items)) {
				return nil, errAt(x.At, "position %d is not in the select list", x.Val.I)
			}
			return items[x.Val.I-1].Expr, nil
		}
	case *ColRef:
		if x.Table == "" {
			for _, it := range items {
				if strings.EqualFold(it.Alias, x.Name) {
					return it.Expr, nil
				}
			}
		}
	}
	return e, nil
}

// indexOrder reports whether scanning src already produces the order.
func indexOrder(s *scope, src *source, order []OrderItem) bool {
	cols := src.acc.ix.Columns[len(src.acc.eq):]
	if len(order) > len(cols) {
		return src.acc.point()
	}
	for i, o := range order {
		c, ok := o.Expr.(*ColRef)
		if !ok || o.Desc {
			return false
		}
		if at, err := s.resolve(c); err != nil || at != cols[i] {
			return false
		}
	}
	return true
}

func (q *query) describe(st *Select, order []OrderItem) {
	for i, src := range q.srcs {
		q.explain = append(q.explain, src.explain(i == 0)...)
	}
	add := func(f string, a ...any) { q.explain = append(q.explain, fmt.Sprintf(f, a...)) }
	if q.group != nil {
		if len(st.GroupBy) > 0 {
			add("Aggregate by %s", joinExprs(st.GroupBy))
		} else {
			add("Aggregate all rows")
		}
		if st.Having != nil {
			add("  Filter: %s", bare(st.Having))
		}
	}
	if len(order) > 0 {
		var s []string
		for _, o := range order {
			d := bare(o.Expr)
			if o.Desc {
				d += " DESC"
			}
			s = append(s, d)
		}
		if q.sorted {
			add("Already ordered by %s", strings.Join(s, ", "))
		} else {
			add("Sort by %s", strings.Join(s, ", "))
		}
	}
	if q.limit >= 0 || q.offset > 0 {
		l := "all"
		if q.limit >= 0 {
			l = fmt.Sprint(q.limit)
		}
		add("Limit %s, offset %d", l, q.offset)
	}
}

func (q *query) run(tx *mvcc.Tx) (*Result, error) {
	res := &Result{Columns: q.names, Rows: [][]Value{}}
	type sortRow struct{ key, out []Value }
	var pending []sortRow
	skip := q.offset
	eval := func(ns []node, row []Value) ([]Value, error) {
		out := make([]Value, len(ns))
		for i, n := range ns {
			var err error
			if out[i], err = n.eval(row); err != nil {
				return nil, err
			}
		}
		return out, nil
	}
	mustSort := len(q.order) > 0 && !q.sorted
	emit := func(row []Value) error {
		if !mustSort {
			if q.limit >= 0 && int64(len(res.Rows)) >= q.limit {
				return errStop
			}
			if skip > 0 {
				skip--
				return nil
			}
		}
		out, err := eval(q.items, row)
		if err != nil {
			return err
		}
		if !mustSort {
			res.Rows = append(res.Rows, out)
			return nil
		}
		key := make([]Value, len(q.order))
		for i, o := range q.order {
			if key[i], err = o.n.eval(row); err != nil {
				return err
			}
		}
		pending = append(pending, sortRow{key, out})
		return nil
	}
	var err error
	if row := make([]Value, q.width); q.group == nil {
		err = join(tx, q.srcs, 0, row, emit)
	} else {
		err = q.aggregate(tx, row, emit)
	}
	if err != nil && err != errStop {
		return nil, err
	}
	if mustSort {
		slices.SortStableFunc(pending, func(a, b sortRow) int {
			for i, o := range q.order {
				if c := sortCompare(a.key[i], b.key[i]); c != 0 {
					if o.desc {
						return -c
					}
					return c
				}
			}
			return 0
		})
		from := min(q.offset, int64(len(pending)))
		to := int64(len(pending))
		if q.limit >= 0 && q.limit < to-from {
			to = from + q.limit
		}
		for _, r := range pending[from:to] {
			res.Rows = append(res.Rows, r.out)
		}
	}
	return res, nil
}

// aggregate groups in memory and emits groups in order of first appearance.
func (q *query) aggregate(tx *mvcc.Tx, row []Value, emit func([]Value) error) error {
	type groupState struct {
		keys []Value
		aggs []aggState
	}
	index := map[string]*groupState{}
	var groups []*groupState
	get := func(id string, keys []Value) *groupState {
		g := index[id]
		if g == nil {
			g = &groupState{keys, make([]aggState, len(q.group.aggs))}
			index[id] = g
			groups = append(groups, g)
		}
		return g
	}
	err := join(tx, q.srcs, 0, row, func(row []Value) error {
		var id []byte
		keys := make([]Value, len(q.keys))
		for i, k := range q.keys {
			v, err := k.eval(row)
			if err != nil {
				return err
			}
			keys[i] = v
			id = encodeKey(id, v)
		}
		g := get(string(id), keys)
		for i, a := range q.group.aggs {
			if err := a.add(&g.aggs[i], row); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	if len(q.keys) == 0 { // an empty table still has one group
		get("", nil)
	}
	for _, g := range groups {
		out := slices.Clone(g.keys)
		for i, a := range q.group.aggs {
			v, err := a.result(&g.aggs[i])
			if err != nil {
				return err
			}
			out = append(out, v)
		}
		if q.having != nil {
			if ok, err := all([]cond{*q.having}, out); err != nil {
				return err
			} else if !ok {
				continue
			}
		}
		if err := emit(out); err != nil {
			return err
		}
	}
	return nil
}

func explain(tx *mvcc.Tx, st Stmt, args []Value) (*Result, error) {
	var lines []string
	switch st := st.(type) {
	case *Select:
		q, err := planSelect(tx, st, args)
		if err != nil {
			return nil, err
		}
		lines = q.explain
	case *Update:
		m, err := planUpdate(tx, st, args)
		if err != nil {
			return nil, err
		}
		lines = append([]string{"Update " + m.src.tab.Name}, m.src.explain(true)...)
	case *Delete:
		m, err := planDelete(tx, st, args)
		if err != nil {
			return nil, err
		}
		lines = append([]string{"Delete from " + m.src.tab.Name}, m.src.explain(true)...)
	case *Insert:
		lines = []string{fmt.Sprintf("Insert %d rows into %s", len(st.Rows), st.Table)}
	default:
		return nil, &Error{Msg: "EXPLAIN supports SELECT, INSERT, UPDATE and DELETE"}
	}
	r := &Result{Columns: []string{"plan"}}
	for _, l := range lines {
		r.Rows = append(r.Rows, []Value{TextValue(l)})
	}
	return r, nil
}
