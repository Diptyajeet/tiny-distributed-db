package sql

import "strings"

// Stmt is a parsed statement.
type Stmt interface{ stmt() }

type ColumnDef struct {
	Name    string
	Type    Type
	NotNull bool
	Pos     Pos
}

type IndexDef struct {
	Name    string
	Columns []string
	Unique  bool
	Pos     Pos
}

type CreateTable struct {
	Name        string
	IfNotExists bool
	Columns     []ColumnDef
	Primary     []string
	Uniques     []IndexDef
	Pos         Pos
}

type DropTable struct {
	Name     string
	IfExists bool
	Pos      Pos
}

type CreateIndex struct {
	IndexDef
	Table string
}

type Insert struct {
	Table   string
	Columns []string // nil means all, in order
	Rows    [][]Expr
	Pos     Pos
}

type SelectItem struct {
	Expr  Expr // nil for * and t.*
	Table string
	Alias string
	Pos   Pos
}

type TableRef struct {
	Name, Alias string
	Left        bool
	On          Expr // nil for the first table
	Pos         Pos
}

type OrderItem struct {
	Expr Expr
	Desc bool
}

type Select struct {
	Items         []SelectItem
	From          []TableRef
	Where         Expr
	GroupBy       []Expr
	Having        Expr
	OrderBy       []OrderItem
	Limit, Offset Expr
}

type Assignment struct {
	Column string
	Expr   Expr
	Pos    Pos
}

type Update struct {
	Table string
	Set   []Assignment
	Where Expr
	Pos   Pos
}

type Delete struct {
	Table string
	Where Expr
	Pos   Pos
}

type Explain struct{ Stmt Stmt }
type ShowTables struct{}
type Begin struct{}
type Commit struct{}
type Rollback struct{}

func (*CreateTable) stmt() {}
func (*DropTable) stmt()   {}
func (*CreateIndex) stmt() {}
func (*Insert) stmt()      {}
func (*Select) stmt()      {}
func (*Update) stmt()      {}
func (*Delete) stmt()      {}
func (*Explain) stmt()     {}
func (*ShowTables) stmt()  {}
func (*Begin) stmt()       {}
func (*Commit) stmt()      {}
func (*Rollback) stmt()    {}

// Expr is a parsed expression. String gives back equivalent SQL.
type Expr interface {
	Pos() Pos
	String() string
}

type (
	Literal struct {
		At  Pos
		Val Value
	}
	Param struct {
		At    Pos
		Index int // from 0
	}
	ColRef struct {
		At          Pos
		Table, Name string
	}
	Unary struct {
		At Pos
		Op string // "-" or "NOT"
		X  Expr
	}
	Binary struct {
		At   Pos
		Op   string
		L, R Expr
	}
	IsNull struct {
		At  Pos
		X   Expr
		Not bool
	}
	InList struct {
		At   Pos
		X    Expr
		List []Expr
		Not  bool
	}
	Call struct {
		At       Pos
		Func     string
		Star     bool
		Distinct bool
		Arg      Expr
	}
)

func (e *Literal) Pos() Pos { return e.At }
func (e *Param) Pos() Pos   { return e.At }
func (e *ColRef) Pos() Pos  { return e.At }
func (e *Unary) Pos() Pos   { return e.At }
func (e *Binary) Pos() Pos  { return e.At }
func (e *IsNull) Pos() Pos  { return e.At }
func (e *InList) Pos() Pos  { return e.At }
func (e *Call) Pos() Pos    { return e.At }

func quoteIdent(s string) string {
	for i, r := range s {
		if !(isWordStart(r) || i > 0 && r >= '0' && r <= '9') || reserved[strings.ToUpper(s)] {
			return `"` + strings.ReplaceAll(s, `"`, `""`) + `"`
		}
	}
	return s
}

func (e *Literal) String() string { return e.Val.literal() }
func (e *Param) String() string   { return "?" }
func (e *ColRef) String() string {
	if e.Table != "" {
		return quoteIdent(e.Table) + "." + quoteIdent(e.Name)
	}
	return quoteIdent(e.Name)
}
func (e *Unary) String() string {
	if e.Op == "NOT" {
		return "(NOT " + e.X.String() + ")"
	}
	if l, ok := e.X.(*Literal); ok && l.Val.T.numeric() {
		return "(- (" + l.String() + "))" // or it would read back as a literal
	}
	return "(- " + e.X.String() + ")"
}
func (e *Binary) String() string { return "(" + e.L.String() + " " + e.Op + " " + e.R.String() + ")" }
func (e *IsNull) String() string {
	if e.Not {
		return "(" + e.X.String() + " IS NOT NULL)"
	}
	return "(" + e.X.String() + " IS NULL)"
}
func (e *InList) String() string {
	op := " IN ("
	if e.Not {
		op = " NOT IN ("
	}
	return "(" + e.X.String() + op + joinExprs(e.List) + "))"
}
func (e *Call) String() string {
	switch {
	case e.Star:
		return e.Func + "(*)"
	case e.Distinct:
		return e.Func + "(DISTINCT " + e.Arg.String() + ")"
	}
	return e.Func + "(" + e.Arg.String() + ")"
}

func joinExprs(es []Expr) string {
	var s []string
	for _, e := range es {
		s = append(s, e.String())
	}
	return strings.Join(s, ", ")
}

// bare drops the outermost parentheses for display.
func bare(e Expr) string {
	s := e.String()
	switch e.(type) {
	case *Unary, *Binary, *IsNull, *InList:
		return s[1 : len(s)-1]
	}
	return s
}

// walk visits e and everything inside it.
func walk(e Expr, fn func(Expr)) {
	if e == nil {
		return
	}
	fn(e)
	switch e := e.(type) {
	case *Unary:
		walk(e.X, fn)
	case *Binary:
		walk(e.L, fn)
		walk(e.R, fn)
	case *IsNull:
		walk(e.X, fn)
	case *InList:
		walk(e.X, fn)
		for _, x := range e.List {
			walk(x, fn)
		}
	case *Call:
		if e.Arg != nil {
			walk(e.Arg, fn)
		}
	}
}
