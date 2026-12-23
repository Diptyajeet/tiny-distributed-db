package sql

import (
	"math"
	"strconv"
	"strings"
)

// reserved words cannot be bare identifiers, which keeps aliases unambiguous.
var reserved = map[string]bool{}

func init() {
	for _, w := range strings.Fields(`SELECT FROM WHERE GROUP BY HAVING ORDER LIMIT OFFSET INSERT INTO VALUES
		UPDATE SET DELETE CREATE DROP TABLE INDEX UNIQUE PRIMARY ON JOIN INNER LEFT OUTER AS AND OR NOT NULL IS IN
		BETWEEN LIKE TRUE FALSE ASC DESC DISTINCT EXPLAIN BEGIN COMMIT ROLLBACK`) {
		reserved[w] = true
	}
}

var typeNames = map[string]Type{
	"INT": Int, "INTEGER": Int, "BIGINT": Int, "FLOAT": Float, "REAL": Float, "DOUBLE": Float,
	"TEXT": Text, "VARCHAR": Text, "STRING": Text, "BOOL": Bool, "BOOLEAN": Bool,
}

const maxDepth = 200 // of nested expressions, to protect the stack

type parser struct {
	lex    lexer
	tok    token
	params int
	depth  int
}

// The parser reports errors by panicking with *Error; Parse recovers them.
func (p *parser) fail(pos Pos, format string, args ...any) { panic(errAt(pos, format, args...)) }

func (p *parser) advance() token {
	t := p.tok
	next, err := p.lex.next()
	if err != nil {
		panic(err)
	}
	p.tok = next
	return t
}

// Parse parses exactly one statement, with an optional final semicolon.
func Parse(src string) (Stmt, error) {
	all, err := ParseAll(src)
	switch {
	case err != nil:
		return nil, err
	case len(all) == 0:
		return nil, errAt(Pos{1, 1}, "empty statement")
	case len(all) > 1:
		return nil, errAt(Pos{1, 1}, "expected one statement but found %d", len(all))
	}
	return all[0], nil
}

// ParseAll parses statements separated by semicolons.
func ParseAll(src string) (out []Stmt, err error) {
	defer func() {
		if r := recover(); r != nil {
			e, ok := r.(*Error)
			if !ok {
				panic(r)
			}
			out, err = nil, e
		}
	}()
	p := &parser{lex: lexer{src: src, pos: Pos{1, 1}}}
	p.advance()
	for {
		for p.symbol(";") {
		}
		if p.tok.kind == tokEOF {
			return out, nil
		}
		p.params = 0
		out = append(out, p.statement())
		if p.tok.kind != tokEOF && !p.symbol(";") {
			p.fail(p.tok.pos, "unexpected %v after the end of the statement", p.tok)
		}
	}
}

func (p *parser) is(word string) bool { return p.tok.kind == tokWord && p.tok.up == word }

func (p *parser) keyword(word string) bool {
	if p.is(word) {
		p.advance()
		return true
	}
	return false
}

func (p *parser) symbol(s string) bool {
	if p.tok.kind == tokSymbol && p.tok.text == s {
		p.advance()
		return true
	}
	return false
}

func (p *parser) expect(words ...string) {
	for _, w := range words {
		if !p.keyword(w) {
			p.fail(p.tok.pos, "expected %s but found %v", w, p.tok)
		}
	}
}

func (p *parser) expectSymbol(s string) {
	if !p.symbol(s) {
		p.fail(p.tok.pos, "expected %q but found %v", s, p.tok)
	}
}

func (p *parser) name(what string) string {
	switch {
	case p.tok.kind == tokQuoted:
		return p.advance().text
	case p.tok.kind == tokWord && !reserved[p.tok.up]:
		return p.advance().text
	case p.tok.kind == tokWord:
		p.fail(p.tok.pos, "expected %s but found the reserved word %s (put it in double quotes to use it as a name)", what, p.tok.up)
	}
	p.fail(p.tok.pos, "expected %s but found %v", what, p.tok)
	return ""
}

func (p *parser) nameList(what string) (out []string) {
	p.expectSymbol("(")
	for {
		out = append(out, p.name(what))
		if !p.symbol(",") {
			p.expectSymbol(")")
			return out
		}
	}
}

func (p *parser) statement() Stmt {
	pos := p.tok.pos
	switch {
	case p.keyword("SELECT"):
		return p.selectStmt()
	case p.keyword("INSERT"):
		return p.insert(pos)
	case p.keyword("UPDATE"):
		return p.update(pos)
	case p.keyword("DELETE"):
		p.expect("FROM")
		d := &Delete{Pos: p.tok.pos, Table: p.name("a table name")}
		d.Where = p.where()
		return d
	case p.keyword("CREATE"):
		if p.keyword("TABLE") {
			return p.createTable()
		}
		unique := p.keyword("UNIQUE")
		if !p.is("INDEX") {
			p.fail(p.tok.pos, "expected TABLE, INDEX or UNIQUE INDEX but found %v", p.tok)
		}
		p.advance()
		c := &CreateIndex{IndexDef: IndexDef{Pos: p.tok.pos, Unique: unique, Name: p.name("an index name")}}
		p.expect("ON")
		c.Table = p.name("a table name")
		c.Columns = p.nameList("a column name")
		return c
	case p.keyword("DROP"):
		p.expect("TABLE")
		d := &DropTable{}
		if p.keyword("IF") {
			p.expect("EXISTS")
			d.IfExists = true
		}
		d.Pos = p.tok.pos
		d.Name = p.name("a table name")
		return d
	case p.keyword("EXPLAIN"):
		if p.is("EXPLAIN") {
			p.fail(p.tok.pos, "EXPLAIN cannot be nested")
		}
		return &Explain{p.statement()}
	case p.keyword("SHOW"):
		p.expect("TABLES")
		return &ShowTables{}
	case p.keyword("BEGIN"):
		p.keyword("TRANSACTION")
		return &Begin{}
	case p.keyword("COMMIT"):
		return &Commit{}
	case p.keyword("ROLLBACK"):
		return &Rollback{}
	}
	p.fail(pos, "expected a statement such as SELECT, INSERT or CREATE but found %v", p.tok)
	return nil
}

func (p *parser) createTable() Stmt {
	c := &CreateTable{}
	if p.keyword("IF") {
		p.expect("NOT")
		p.expect("EXISTS")
		c.IfNotExists = true
	}
	c.Pos = p.tok.pos
	c.Name = p.name("a table name")
	p.expectSymbol("(")
	primary := func(pos Pos, cols []string) {
		if c.Primary != nil {
			p.fail(pos, "table %s has more than one PRIMARY KEY", c.Name)
		}
		c.Primary = cols
	}
	for {
		pos := p.tok.pos
		switch {
		case p.keyword("PRIMARY"):
			p.expect("KEY")
			primary(pos, p.nameList("a column name"))
		case p.keyword("UNIQUE"):
			c.Uniques = append(c.Uniques, IndexDef{Columns: p.nameList("a column name"), Unique: true, Pos: pos})
		default:
			d := ColumnDef{Name: p.name("a column name"), Pos: pos}
			t, ok := typeNames[p.tok.up]
			if p.tok.kind != tokWord || !ok {
				p.fail(p.tok.pos, "expected a type (INT, FLOAT, TEXT or BOOL) but found %v", p.tok)
			}
			p.advance()
			d.Type = t
		constraints:
			for {
				cpos := p.tok.pos
				switch {
				case p.keyword("PRIMARY"):
					p.expect("KEY")
					primary(cpos, []string{d.Name})
				case p.keyword("NOT"):
					p.expect("NULL")
					d.NotNull = true
				case p.keyword("NULL"):
				case p.keyword("UNIQUE"):
					c.Uniques = append(c.Uniques, IndexDef{Columns: []string{d.Name}, Unique: true, Pos: cpos})
				default:
					break constraints
				}
			}
			c.Columns = append(c.Columns, d)
		}
		if !p.symbol(",") {
			p.expectSymbol(")")
			return c
		}
	}
}

func (p *parser) insert(Pos) Stmt {
	p.expect("INTO")
	s := &Insert{Pos: p.tok.pos, Table: p.name("a table name")}
	if p.tok.kind == tokSymbol && p.tok.text == "(" {
		s.Columns = p.nameList("a column name")
	}
	p.expect("VALUES")
	for {
		p.expectSymbol("(")
		s.Rows = append(s.Rows, p.exprList())
		p.expectSymbol(")")
		if !p.symbol(",") {
			return s
		}
	}
}

func (p *parser) update(Pos) Stmt {
	s := &Update{Pos: p.tok.pos, Table: p.name("a table name")}
	p.expect("SET")
	for {
		a := Assignment{Pos: p.tok.pos, Column: p.name("a column name")}
		p.expectSymbol("=")
		a.Expr = p.expr()
		s.Set = append(s.Set, a)
		if !p.symbol(",") {
			s.Where = p.where()
			return s
		}
	}
}

func (p *parser) where() Expr {
	if p.keyword("WHERE") {
		return p.expr()
	}
	return nil
}

func (p *parser) alias() string {
	if p.keyword("AS") || p.tok.kind == tokQuoted || p.tok.kind == tokWord && !reserved[p.tok.up] {
		return p.name("an alias")
	}
	return ""
}

func (p *parser) tableRef() TableRef {
	t := TableRef{Pos: p.tok.pos, Name: p.name("a table name")}
	if t.Alias = p.alias(); t.Alias == "" {
		t.Alias = t.Name
	}
	return t
}

func (p *parser) selectStmt() *Select {
	s := &Select{}
	if p.is("DISTINCT") {
		p.fail(p.tok.pos, "SELECT DISTINCT is not supported; use GROUP BY")
	}
	for {
		it := SelectItem{Pos: p.tok.pos}
		if !p.symbol("*") {
			it.Expr = p.expr()
			if c, ok := it.Expr.(*ColRef); ok && c.Name == "*" && c.Table != "" {
				it.Expr, it.Table = nil, c.Table
			} else {
				it.Alias = p.alias()
			}
		}
		s.Items = append(s.Items, it)
		if !p.symbol(",") {
			break
		}
	}
	if p.keyword("FROM") {
		s.From = append(s.From, p.tableRef())
		for {
			left := false
			if p.keyword("LEFT") {
				p.keyword("OUTER")
				p.expect("JOIN")
				left = true
			} else if p.keyword("INNER") {
				p.expect("JOIN")
			} else if !p.keyword("JOIN") {
				break
			}
			t := p.tableRef()
			t.Left = left
			p.expect("ON")
			t.On = p.expr()
			s.From = append(s.From, t)
		}
		if p.tok.kind == tokSymbol && p.tok.text == "," {
			p.fail(p.tok.pos, "comma joins are not supported; use JOIN ... ON")
		}
	}
	s.Where = p.where()
	if p.keyword("GROUP") {
		p.expect("BY")
		s.GroupBy = p.exprList()
	}
	if p.keyword("HAVING") {
		s.Having = p.expr()
	}
	if p.keyword("ORDER") {
		p.expect("BY")
		for {
			o := OrderItem{Expr: p.expr()}
			if p.keyword("DESC") {
				o.Desc = true
			} else {
				p.keyword("ASC")
			}
			s.OrderBy = append(s.OrderBy, o)
			if !p.symbol(",") {
				break
			}
		}
	}
	if p.keyword("LIMIT") {
		s.Limit = p.expr()
	}
	if p.keyword("OFFSET") {
		s.Offset = p.expr()
	}
	return s
}

func (p *parser) exprList() (out []Expr) {
	for {
		out = append(out, p.expr())
		if !p.symbol(",") {
			return out
		}
	}
}

func (p *parser) enter() func() {
	if p.depth++; p.depth > maxDepth {
		p.fail(p.tok.pos, "expression is nested too deeply")
	}
	return func() { p.depth-- }
}

// expr parses, from loosest to tightest: OR, AND, NOT, comparison, ||,
// + and -, * / %, unary minus.
func (p *parser) expr() Expr {
	defer p.enter()()
	return p.binary(0)
}

var levels = [][]string{{"OR"}, {"AND"}, nil, {"||"}, {"+", "-"}, {"*", "/", "%"}}

// binary builds left-associative chains, which a long input can make very
// deep, so chain length counts against the nesting limit too.
func (p *parser) binary(level int) Expr {
	switch level {
	case 2:
		return p.not()
	case len(levels):
		return p.unary()
	}
	l := p.binary(level + 1)
	for n := 0; ; n++ {
		op := ""
		for _, o := range levels[level] {
			if p.tok.kind == tokWord && p.tok.up == o || p.tok.kind == tokSymbol && p.tok.text == o {
				op = o
			}
		}
		if op == "" {
			return l
		}
		if n > 5000 {
			p.fail(p.tok.pos, "expression is too long")
		}
		pos := p.advance().pos
		l = &Binary{pos, op, l, p.binary(level + 1)}
	}
}

func (p *parser) not() Expr {
	if p.is("NOT") {
		defer p.enter()()
		pos := p.advance().pos
		return &Unary{pos, "NOT", p.not()}
	}
	return p.comparison()
}

func (p *parser) comparison() Expr {
	l := p.binary(3)
	compared := false
	for {
		pos := p.tok.pos
		if p.tok.kind == tokSymbol {
			op := p.tok.text
			switch op {
			case "!=":
				op = "<>"
			case "=", "<>", "<", "<=", ">", ">=":
			default:
				return l
			}
			p.advance()
			r := p.binary(3)
			if compared {
				p.fail(pos, "comparisons cannot be chained; combine them with AND")
			}
			compared = true
			l = &Binary{pos, op, l, r}
			continue
		}
		if p.keyword("IS") {
			not := p.keyword("NOT")
			p.expect("NULL")
			l = &IsNull{pos, l, not}
			continue
		}
		not := p.keyword("NOT")
		switch {
		case p.keyword("IN"):
			p.expectSymbol("(")
			l = &InList{pos, l, p.exprList(), not}
			p.expectSymbol(")")
			continue
		case p.keyword("LIKE"):
			l = &Binary{pos, "LIKE", l, p.binary(3)}
		case p.keyword("BETWEEN"):
			lo := p.binary(3)
			p.expect("AND")
			// Rewriting it lets the planner use it as a range.
			l = &Binary{pos, "AND", &Binary{pos, ">=", l, lo}, &Binary{pos, "<=", l, p.binary(3)}}
		case not:
			p.fail(p.tok.pos, "expected IN, LIKE or BETWEEN after NOT but found %v", p.tok)
		default:
			return l
		}
		if not {
			l = &Unary{pos, "NOT", l}
		}
	}
}

func isComparison(op string) bool {
	switch op {
	case "=", "<>", "<", "<=", ">", ">=":
		return true
	}
	return false
}

func (p *parser) unary() Expr {
	pos := p.tok.pos
	if p.symbol("+") {
		defer p.enter()()
		return p.unary()
	}
	if !p.symbol("-") {
		return p.primary()
	}
	defer p.enter()()
	if p.tok.kind == tokNumber { // so that the smallest INT can be written
		return &Literal{pos, p.number("-")}
	}
	return &Unary{pos, "-", p.unary()}
}

func (p *parser) number(sign string) Value {
	t := p.advance()
	if !strings.ContainsAny(t.text, ".eE") {
		i, err := strconv.ParseInt(sign+t.text, 10, 64)
		if err != nil {
			p.fail(t.pos, "%s%s is out of range for INT", sign, t.text)
		}
		return IntValue(i)
	}
	f, err := strconv.ParseFloat(sign+t.text, 64)
	if err != nil || math.IsInf(f, 0) {
		p.fail(t.pos, "%s%s is out of range for FLOAT", sign, t.text)
	}
	return FloatValue(f)
}

var aggregates = map[string]bool{"COUNT": true, "SUM": true, "AVG": true, "MIN": true, "MAX": true}

func (p *parser) primary() Expr {
	t := p.tok
	switch {
	case t.kind == tokNumber:
		return &Literal{t.pos, p.number("")}
	case t.kind == tokString:
		p.advance()
		return &Literal{t.pos, TextValue(t.text)}
	case p.symbol("?"):
		p.params++
		return &Param{t.pos, p.params - 1}
	case p.symbol("("):
		e := p.expr()
		p.expectSymbol(")")
		return e
	case p.keyword("NULL"):
		return &Literal{t.pos, Value{}}
	case p.keyword("TRUE"):
		return &Literal{t.pos, BoolValue(true)}
	case p.keyword("FALSE"):
		return &Literal{t.pos, BoolValue(false)}
	}
	if t.kind == tokEOF || t.kind == tokSymbol {
		p.fail(t.pos, "expected an expression but found %v", t)
	}
	name := p.name("an expression")
	if p.symbol("(") {
		if t.kind != tokWord || !aggregates[t.up] {
			p.fail(t.pos, "unknown function %s (supported: COUNT, SUM, AVG, MIN, MAX)", name)
		}
		c := &Call{At: t.pos, Func: t.up}
		if p.symbol("*") {
			if c.Func != "COUNT" {
				p.fail(t.pos, "%s(*) is not valid; only COUNT accepts *", c.Func)
			}
			c.Star = true
		} else {
			c.Distinct = p.keyword("DISTINCT")
			c.Arg = p.expr()
		}
		p.expectSymbol(")")
		return c
	}
	if p.symbol(".") {
		if p.symbol("*") {
			return &ColRef{t.pos, name, "*"}
		}
		return &ColRef{t.pos, name, p.name("a column name")}
	}
	return &ColRef{At: t.pos, Name: name}
}
