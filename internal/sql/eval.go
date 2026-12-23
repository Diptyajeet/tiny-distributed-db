package sql

import (
	"math"
	"slices"
	"strings"
)

// node is a type-checked expression ready to run against a row.
type node struct {
	typ  Type
	eval func(row []Value) (Value, error)
}

type scopeCol struct {
	table, name string
	typ         Type
}

// scope resolves names. Rows are laid out in the order of cols.
type scope struct {
	cols  []scopeCol
	args  []Value
	group *grouping // set while compiling expressions evaluated per group
	noAgg string    // where aggregates are forbidden, for the error message
}

// grouping lays out a group's row: the GROUP BY values, then the aggregates.
type grouping struct {
	keys  []string
	types []Type
	aggs  []*aggregate
}

type aggregate struct {
	id       string
	fn       string
	distinct bool
	star     bool
	arg      node
	typ      Type
}

func (s *scope) resolve(c *ColRef) (int, error) {
	found := -1
	for i, col := range s.cols {
		if strings.EqualFold(col.name, c.Name) && (c.Table == "" || strings.EqualFold(col.table, c.Table)) {
			if found >= 0 {
				return 0, errAt(c.At, "column %q is ambiguous; qualify it with a table name", c.Name)
			}
			found = i
		}
	}
	if found < 0 {
		return 0, errAt(c.At, "column %s does not exist", c)
	}
	return found, nil
}

// identity describes e independently of how its columns were spelled.
func (s *scope) identity(e Expr) string {
	switch e := e.(type) {
	case *ColRef:
		if i, err := s.resolve(e); err == nil {
			return "#" + IntValue(int64(i)).String()
		}
		return "?" + e.String()
	case *Param:
		return "$" + IntValue(int64(e.Index)).String()
	case *Unary:
		return "(" + e.Op + " " + s.identity(e.X) + ")"
	case *Binary:
		return "(" + s.identity(e.L) + " " + e.Op + " " + s.identity(e.R) + ")"
	case *IsNull:
		return "(" + s.identity(e.X) + map[bool]string{false: " IS NULL)", true: " IS NOT NULL)"}[e.Not]
	case *InList:
		out := "(" + s.identity(e.X) + map[bool]string{false: " IN", true: " NOT IN"}[e.Not]
		for _, x := range e.List {
			out += "," + s.identity(x)
		}
		return out + ")"
	case *Call:
		out := e.Func + "("
		if e.Distinct {
			out += "DISTINCT "
		}
		if e.Star {
			return out + "*)"
		}
		return out + s.identity(e.Arg) + ")"
	}
	return e.String()
}

func constant(v Value) node {
	return node{v.T, func([]Value) (Value, error) { return v, nil }}
}

func slot(i int, t Type) node {
	return node{t, func(row []Value) (Value, error) { return row[i], nil }}
}

func (s *scope) compile(e Expr) (node, error) {
	if s.group != nil {
		if i := slices.Index(s.group.keys, s.identity(e)); i >= 0 {
			return slot(i, s.group.types[i]), nil
		}
	}
	switch e := e.(type) {
	case *Literal:
		return constant(e.Val), nil
	case *Param:
		if e.Index >= len(s.args) {
			return node{}, errAt(e.At, "no value was given for parameter %d", e.Index+1)
		}
		return constant(s.args[e.Index]), nil
	case *ColRef:
		i, err := s.resolve(e)
		if err != nil {
			return node{}, err
		}
		if s.group != nil {
			return node{}, errAt(e.At, "column %s must appear in GROUP BY or inside an aggregate", e)
		}
		return slot(i, s.cols[i].typ), nil
	case *Unary:
		return s.compileUnary(e)
	case *Binary:
		return s.compileBinary(e)
	case *IsNull:
		x, err := s.compile(e.X)
		return node{Bool, func(row []Value) (Value, error) {
			v, err := x.eval(row)
			return BoolValue(v.IsNull() != e.Not), err
		}}, err
	case *InList:
		return s.compileIn(e)
	case *Call:
		return s.compileCall(e)
	}
	return node{}, errAt(e.Pos(), "unsupported expression")
}

func (s *scope) compileUnary(e *Unary) (node, error) {
	x, err := s.compile(e.X)
	if err != nil {
		return x, err
	}
	if e.Op == "NOT" {
		if x.typ != Bool && x.typ != Null {
			return x, errAt(e.At, "NOT needs a BOOL, not %v", x.typ)
		}
		return node{Bool, func(row []Value) (Value, error) {
			v, err := x.eval(row)
			if err != nil || v.IsNull() {
				return Value{}, err
			}
			return BoolValue(!v.B), nil
		}}, nil
	}
	if !x.typ.numeric() && x.typ != Null {
		return x, errAt(e.At, "cannot negate %v", x.typ)
	}
	return node{x.typ, func(row []Value) (Value, error) {
		v, err := x.eval(row)
		switch {
		case err != nil || v.IsNull():
			return Value{}, err
		case v.T == Float:
			return FloatValue(-v.F), nil
		case v.I == math.MinInt64:
			return Value{}, errAt(e.At, "INT overflow")
		}
		return IntValue(-v.I), nil
	}}, nil
}

func comparable(a, b Type) bool {
	return a == b || a == Null || b == Null || a.numeric() && b.numeric()
}

func (s *scope) compileBinary(e *Binary) (node, error) {
	l, err := s.compile(e.L)
	if err != nil {
		return l, err
	}
	r, err := s.compile(e.R)
	if err != nil {
		return r, err
	}
	// strict runs fn only when neither side is NULL.
	strict := func(t Type, fn func(a, b Value) (Value, error)) node {
		return node{t, func(row []Value) (Value, error) {
			a, err := l.eval(row)
			if err != nil || a.IsNull() {
				return Value{}, err
			}
			b, err := r.eval(row)
			if err != nil || b.IsNull() {
				return Value{}, err
			}
			return fn(a, b)
		}}
	}
	both := func(want Type) error {
		for _, t := range []Type{l.typ, r.typ} {
			if t != want && t != Null {
				return errAt(e.At, "%s needs %v on both sides, not %v", e.Op, want, t)
			}
		}
		return nil
	}
	switch e.Op {
	case "AND", "OR":
		// The dominant value decides even when the other side is NULL.
		dominant := e.Op == "OR"
		return node{Bool, func(row []Value) (Value, error) {
			a, err := l.eval(row)
			if err != nil || !a.IsNull() && a.B == dominant {
				return a, err
			}
			b, err := r.eval(row)
			if err != nil || !b.IsNull() && b.B == dominant {
				return b, err
			}
			if a.IsNull() || b.IsNull() {
				return Value{}, nil
			}
			return BoolValue(!dominant), nil
		}}, both(Bool)
	case "||":
		return strict(Text, func(a, b Value) (Value, error) { return TextValue(a.S + b.S), nil }), both(Text)
	case "LIKE":
		return strict(Bool, func(a, b Value) (Value, error) { return BoolValue(like(a.S, b.S)), nil }), both(Text)
	}
	if isComparison(e.Op) {
		if !comparable(l.typ, r.typ) {
			return l, errAt(e.At, "cannot compare %v with %v", l.typ, r.typ)
		}
		op := e.Op
		return strict(Bool, func(a, b Value) (Value, error) { return BoolValue(holds(op, compare(a, b))), nil }), nil
	}
	for _, t := range []Type{l.typ, r.typ} {
		if !t.numeric() && t != Null {
			return l, errAt(e.At, "%s needs numbers, not %v", e.Op, t)
		}
	}
	return strict(max(l.typ, r.typ), func(a, b Value) (Value, error) { return arithmetic(e, a, b) }), nil
}

func holds(op string, c int) bool {
	switch op {
	case "=":
		return c == 0
	case "<>":
		return c != 0
	case "<":
		return c < 0
	case "<=":
		return c <= 0
	case ">":
		return c > 0
	}
	return c >= 0
}

func toFloat(v Value) float64 {
	if v.T == Int {
		return float64(v.I)
	}
	return v.F
}

func arithmetic(e *Binary, a, b Value) (Value, error) {
	overflow := errAt(e.At, "%v overflow in %s", max(a.T, b.T), e.Op)
	if a.T == Float || b.T == Float {
		x, y := toFloat(a), toFloat(b)
		if y == 0 && (e.Op == "/" || e.Op == "%") {
			return Value{}, errAt(e.At, "division by zero")
		}
		var f float64
		switch e.Op {
		case "+":
			f = x + y
		case "-":
			f = x - y
		case "*":
			f = x * y
		case "/":
			f = x / y
		case "%":
			f = math.Mod(x, y)
		}
		if math.IsInf(f, 0) || math.IsNaN(f) { // neither can be stored or ordered
			return Value{}, overflow
		}
		return FloatValue(f), nil
	}
	x, y := a.I, b.I
	switch e.Op {
	case "+":
		if s := x + y; (s > x) == (y > 0) {
			return IntValue(s), nil
		}
	case "-":
		if s := x - y; (s < x) == (y > 0) {
			return IntValue(s), nil
		}
	case "*":
		if x == 0 || y == 0 {
			return IntValue(0), nil
		}
		if p := x * y; p/y == x && !(x == -1 && y == math.MinInt64) && !(y == -1 && x == math.MinInt64) {
			return IntValue(p), nil
		}
	default:
		if y == 0 {
			return Value{}, errAt(e.At, "division by zero")
		}
		if y == -1 { // the smallest INT has no positive counterpart
			if e.Op == "%" {
				return IntValue(0), nil
			}
			if x == math.MinInt64 {
				break
			}
		}
		if e.Op == "/" {
			return IntValue(x / y), nil
		}
		return IntValue(x % y), nil
	}
	return Value{}, overflow
}

// like matches % (any run) and _ (any one character). It backtracks only to
// the latest %, so it never takes exponential time.
func like(s, pattern string) bool {
	str, pat := []rune(s), []rune(pattern)
	i, j, star, mark := 0, 0, -1, 0
	for i < len(str) {
		switch {
		case j < len(pat) && pat[j] == '%':
			star, mark = j, i
			j++
		case j < len(pat) && (pat[j] == '_' || pat[j] == str[i]):
			i++
			j++
		case star >= 0:
			mark++
			i, j = mark, star+1
		default:
			return false
		}
	}
	for j < len(pat) && pat[j] == '%' {
		j++
	}
	return j == len(pat)
}

func (s *scope) compileIn(e *InList) (node, error) {
	x, err := s.compile(e.X)
	if err != nil {
		return x, err
	}
	var list []node
	for _, it := range e.List {
		n, err := s.compile(it)
		if err != nil {
			return n, err
		}
		if !comparable(x.typ, n.typ) {
			return n, errAt(it.Pos(), "cannot compare %v with %v", x.typ, n.typ)
		}
		list = append(list, n)
	}
	return node{Bool, func(row []Value) (Value, error) {
		v, err := x.eval(row)
		if err != nil || v.IsNull() {
			return Value{}, err
		}
		unknown := false
		for _, n := range list {
			w, err := n.eval(row)
			if err != nil {
				return Value{}, err
			}
			if w.IsNull() {
				unknown = true
			} else if compare(v, w) == 0 {
				return BoolValue(!e.Not), nil
			}
		}
		if unknown { // it might have been equal to the NULL
			return Value{}, nil
		}
		return BoolValue(e.Not), nil
	}}, nil
}

func (s *scope) compileCall(e *Call) (node, error) {
	if s.group == nil {
		return node{}, errAt(e.At, "%s cannot be used in %s", e.Func, s.noAgg)
	}
	id := s.identity(e)
	for i, a := range s.group.aggs {
		if a.id == id {
			return slot(len(s.group.keys)+i, a.typ), nil
		}
	}
	a := &aggregate{id: id, fn: e.Func, distinct: e.Distinct, star: e.Star, typ: Int}
	if !e.Star {
		inner := scope{cols: s.cols, args: s.args, noAgg: "another aggregate"}
		var err error
		if a.arg, err = inner.compile(e.Arg); err != nil {
			return node{}, err
		}
		t := a.arg.typ
		switch e.Func {
		case "SUM", "AVG":
			if !t.numeric() && t != Null {
				return node{}, errAt(e.At, "%s needs numbers, not %v", e.Func, t)
			}
			if a.typ = t; e.Func == "AVG" {
				a.typ = Float
			}
		case "MIN", "MAX":
			a.typ = t
		}
	}
	s.group.aggs = append(s.group.aggs, a)
	return slot(len(s.group.keys)+len(s.group.aggs)-1, a.typ), nil
}

// aggState accumulates one aggregate for one group.
type aggState struct {
	n    int64
	val  Value // SUM, MIN or MAX so far
	fsum float64
	seen map[string]bool
}

func (a *aggregate) add(st *aggState, row []Value) error {
	if a.star {
		st.n++
		return nil
	}
	v, err := a.arg.eval(row)
	if err != nil || v.IsNull() { // aggregates skip NULL
		return err
	}
	if a.distinct {
		k := string(encodeKey(nil, v))
		if st.seen[k] {
			return nil
		}
		if st.seen == nil {
			st.seen = map[string]bool{}
		}
		st.seen[k] = true
	}
	st.n++
	switch a.fn {
	case "AVG":
		st.fsum += toFloat(v)
	case "SUM":
		if st.n == 1 {
			st.val = v
			return nil
		}
		st.val, err = arithmetic(&Binary{Op: "+"}, st.val, v)
	case "MIN":
		if st.n == 1 || compare(v, st.val) < 0 {
			st.val = v
		}
	case "MAX":
		if st.n == 1 || compare(v, st.val) > 0 {
			st.val = v
		}
	}
	return err
}

func (a *aggregate) result(st *aggState) (Value, error) {
	switch {
	case a.fn == "COUNT":
		return IntValue(st.n), nil
	case st.n == 0:
		return Value{}, nil
	case a.fn == "AVG":
		if math.IsInf(st.fsum, 0) {
			return Value{}, &Error{Msg: "FLOAT overflow in AVG"}
		}
		return FloatValue(st.fsum / float64(st.n)), nil
	}
	return st.val, nil
}
