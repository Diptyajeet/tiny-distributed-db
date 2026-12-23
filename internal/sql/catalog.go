package sql

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/Diptyajeet/tiny-distributed-db/internal/mvcc"
)

// Key layout inside the versioned store. IDs are never reused, so rows of a
// dropped table can never appear in a new one.
//
//	c/id                      last ID handed out
//	c/t/<lower-case name>     table descriptor
//	t<table><index><key...>   row (index 0) or index entry
var keyLastID = []byte("c/id")

const tablePrefix = "c/t/"

// Table is a table descriptor, stored as JSON.
type Table struct {
	ID      uint32
	Name    string
	Columns []Column
	Indexes []*Index // Indexes[0] is the primary key
}

type Column struct {
	Name    string
	Type    Type
	NotNull bool
}

// Index lists column positions. An entry's key is the encoded columns, then
// the primary key unless the entry is unique by itself.
type Index struct {
	ID      uint32
	Name    string
	Columns []int
	Unique  bool
}

func (t *Table) primary() *Index { return t.Indexes[0] }

func (t *Table) column(name string) int {
	return slices.IndexFunc(t.Columns, func(c Column) bool { return strings.EqualFold(c.Name, name) })
}

func descriptorKey(name string) []byte { return []byte(tablePrefix + strings.ToLower(name)) }

func lookupTable(tx *mvcc.Tx, name string) (*Table, error) {
	b, ok, err := tx.Get(descriptorKey(name))
	if err != nil || !ok {
		return nil, err
	}
	t := &Table{}
	return t, json.Unmarshal(b, t)
}

func openTable(tx *mvcc.Tx, name string, pos Pos) (*Table, error) {
	t, err := lookupTable(tx, name)
	if err == nil && t == nil {
		err = errAt(pos, "table %q does not exist", name)
	}
	return t, err
}

// openForWrite also makes commit fail if the table's definition changes, or a
// new index would miss this transaction's rows.
func openForWrite(tx *mvcc.Tx, name string, pos Pos) (*Table, error) {
	t, err := openTable(tx, name, pos)
	if err == nil {
		tx.Check(mvcc.Span{Start: descriptorKey(name)})
	}
	return t, err
}

func saveTable(tx *mvcc.Tx, t *Table) error {
	b, err := json.Marshal(t)
	tx.Put(descriptorKey(t.Name), b)
	return err
}

func nextID(tx *mvcc.Tx) (uint32, error) {
	b, ok, err := tx.Get(keyLastID)
	id := uint32(0)
	if ok {
		id = binary.BigEndian.Uint32(b)
	}
	tx.Put(keyLastID, binary.BigEndian.AppendUint32(nil, id+1))
	return id + 1, err
}

func indexPrefix(t *Table, ix *Index) []byte {
	b := binary.BigEndian.AppendUint32([]byte{'t'}, t.ID)
	return binary.BigEndian.AppendUint32(b, ix.ID)
}

// tableSpan covers every row and index entry.
func tableSpan(t *Table) mvcc.Span {
	p := binary.BigEndian.AppendUint32([]byte{'t'}, t.ID)
	return mvcc.Span{Start: p, End: prefixEnd(p)}
}

func primaryKey(t *Table, row []Value) []byte {
	k := indexPrefix(t, t.primary())
	for _, c := range t.primary().Columns {
		k = encodeKey(k, row[c])
	}
	return k
}

// indexEntry returns the entry's key, and whether that key alone enforces
// uniqueness. SQL treats NULLs as distinct, so a NULL never conflicts.
func indexEntry(t *Table, ix *Index, row []Value) (key []byte, unique bool) {
	key, unique = indexPrefix(t, ix), ix.Unique
	for _, c := range ix.Columns {
		key = encodeKey(key, row[c])
		if row[c].IsNull() {
			unique = false
		}
	}
	if !unique {
		for _, c := range t.primary().Columns {
			key = encodeKey(key, row[c])
		}
	}
	return key, unique
}

func (t *Table) describe(cols []int, row []Value) string {
	var names, vals []string
	for _, c := range cols {
		names = append(names, t.Columns[c].Name)
		vals = append(vals, row[c].literal())
	}
	return fmt.Sprintf("(%s) = (%s)", strings.Join(names, ", "), strings.Join(vals, ", "))
}

func (t *Table) putIndex(tx *mvcc.Tx, ix *Index, row []Value) error {
	k, unique := indexEntry(t, ix, row)
	if unique {
		if _, taken, err := tx.Get(k); err != nil {
			return err
		} else if taken {
			return &Error{Msg: fmt.Sprintf("duplicate value for unique index %s: %s already exists", ix.Name, t.describe(ix.Columns, row))}
		}
	}
	// The value locates the row. A unique entry's key does not contain it.
	tx.Put(k, primaryKey(t, row))
	return nil
}

// insertRow checks every constraint. Two transactions that insert the same
// unique value write the same key, so at most one of them can commit.
func (t *Table) insertRow(tx *mvcc.Tx, row []Value) error {
	for i, c := range t.Columns {
		if c.NotNull && row[i].IsNull() {
			return &Error{Msg: fmt.Sprintf("column %s of table %s cannot be NULL", c.Name, t.Name)}
		}
	}
	k := primaryKey(t, row)
	if _, taken, err := tx.Get(k); err != nil {
		return err
	} else if taken {
		return &Error{Msg: fmt.Sprintf("duplicate primary key in table %s: %s already exists", t.Name, t.describe(t.primary().Columns, row))}
	}
	tx.Put(k, encodeRow(row))
	for _, ix := range t.Indexes[1:] {
		if err := t.putIndex(tx, ix, row); err != nil {
			return err
		}
	}
	return nil
}

func (t *Table) deleteRow(tx *mvcc.Tx, row []Value) {
	tx.Delete(primaryKey(t, row))
	for _, ix := range t.Indexes[1:] {
		k, _ := indexEntry(t, ix, row)
		tx.Delete(k)
	}
}

func (t *Table) resolve(names []string, pos Pos) ([]int, error) {
	var out []int
	for _, n := range names {
		i := t.column(n)
		if i < 0 {
			return nil, errAt(pos, "column %q does not exist in table %s", n, t.Name)
		}
		if slices.Contains(out, i) {
			return nil, errAt(pos, "column %q is listed twice", n)
		}
		out = append(out, i)
	}
	return out, nil
}

func createTable(tx *mvcc.Tx, s *CreateTable) (*Result, error) {
	if old, err := lookupTable(tx, s.Name); err != nil {
		return nil, err
	} else if old != nil {
		if s.IfNotExists {
			return &Result{Message: "table already exists"}, nil
		}
		return nil, errAt(s.Pos, "table %q already exists", s.Name)
	}
	t := &Table{Name: s.Name}
	for _, c := range s.Columns {
		if t.column(c.Name) >= 0 {
			return nil, errAt(c.Pos, "column %q is defined twice", c.Name)
		}
		t.Columns = append(t.Columns, Column{c.Name, c.Type, c.NotNull})
	}
	if s.Primary == nil {
		return nil, errAt(s.Pos, "table %q needs a PRIMARY KEY", s.Name)
	}
	pk, err := t.resolve(s.Primary, s.Pos)
	if err != nil {
		return nil, err
	}
	for _, c := range pk {
		t.Columns[c].NotNull = true
	}
	t.Indexes = []*Index{{Name: "PRIMARY", Columns: pk, Unique: true}}
	for _, u := range s.Uniques {
		cols, err := t.resolve(u.Columns, u.Pos)
		if err != nil {
			return nil, err
		}
		name := strings.ToLower(s.Name + "_" + strings.Join(u.Columns, "_") + "_key")
		if t.index(name) != nil {
			continue // the same constraint, written twice
		}
		t.Indexes = append(t.Indexes, &Index{uint32(len(t.Indexes)), name, cols, true})
	}
	if t.ID, err = nextID(tx); err != nil {
		return nil, err
	}
	return &Result{Message: "table created"}, saveTable(tx, t)
}

func (t *Table) index(name string) *Index {
	for _, ix := range t.Indexes {
		if strings.EqualFold(ix.Name, name) {
			return ix
		}
	}
	return nil
}

func dropTable(tx *mvcc.Tx, s *DropTable) (*Result, error) {
	t, err := lookupTable(tx, s.Name)
	if err != nil {
		return nil, err
	}
	if t == nil {
		if s.IfExists {
			return &Result{Message: "table does not exist"}, nil
		}
		return nil, errAt(s.Pos, "table %q does not exist", s.Name)
	}
	tx.Delete(descriptorKey(s.Name))
	// Rows written by a concurrent transaction would be left behind.
	tx.Check(tableSpan(t))
	tx.DropRange(tableSpan(t))
	return &Result{Message: "table dropped"}, nil
}

func createIndex(tx *mvcc.Tx, s *CreateIndex) (*Result, error) {
	t, err := openForWrite(tx, s.Table, s.Pos)
	if err != nil {
		return nil, err
	}
	if t.index(s.Name) != nil {
		return nil, errAt(s.Pos, "index %q already exists on table %s", s.Name, t.Name)
	}
	cols, err := t.resolve(s.Columns, s.Pos)
	if err != nil {
		return nil, err
	}
	ix := &Index{t.Indexes[len(t.Indexes)-1].ID + 1, s.Name, cols, s.Unique}
	t.Indexes = append(t.Indexes, ix)
	// A row committed after this snapshot would be missing from the index, so
	// any such write must make this statement fail.
	tx.Check(tableSpan(t))
	p := indexPrefix(t, t.primary())
	row := make([]Value, len(t.Columns))
	n := 0
	err = tx.Scan(p, prefixEnd(p), func(_, v []byte) (bool, error) {
		if err := decodeRow(v, row); err != nil {
			return false, err
		}
		n++
		return true, t.putIndex(tx, ix, row)
	})
	if err != nil {
		return nil, err
	}
	return &Result{Message: fmt.Sprintf("index created over %d rows", n)}, saveTable(tx, t)
}

func showTables(tx *mvcc.Tx) (*Result, error) {
	r := &Result{Columns: []string{"table", "columns", "indexes"}}
	err := tx.Scan([]byte(tablePrefix), prefixEnd([]byte(tablePrefix)), func(_, v []byte) (bool, error) {
		t := &Table{}
		if err := json.Unmarshal(v, t); err != nil {
			return false, err
		}
		var cols, idx []string
		for _, c := range t.Columns {
			s := quoteIdent(c.Name) + " " + c.Type.String()
			if c.NotNull {
				s += " NOT NULL"
			}
			cols = append(cols, s)
		}
		for _, ix := range t.Indexes {
			var names []string
			for _, c := range ix.Columns {
				names = append(names, quoteIdent(t.Columns[c].Name))
			}
			kind := ""
			if ix.Unique && ix.ID != 0 {
				kind = "UNIQUE "
			}
			idx = append(idx, fmt.Sprintf("%s%s (%s)", kind, ix.Name, strings.Join(names, ", ")))
		}
		r.Rows = append(r.Rows, []Value{TextValue(t.Name), TextValue(strings.Join(cols, ", ")), TextValue(strings.Join(idx, ", "))})
		return true, nil
	})
	return r, err
}
