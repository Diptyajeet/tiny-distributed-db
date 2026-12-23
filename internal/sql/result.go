package sql

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/Diptyajeet/tiny-distributed-db/internal/mvcc"
)

// MarshalJSON writes a FLOAT with a decimal point or exponent, so that the
// type survives the trip: 1 is an INT and 1.0 is a FLOAT.
func (v Value) MarshalJSON() ([]byte, error) {
	switch v.T {
	case Null:
		return []byte("null"), nil
	case Text:
		return json.Marshal(v.S)
	}
	return []byte(v.String()), nil
}

func (v *Value) UnmarshalJSON(b []byte) error {
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	var x any
	if err := d.Decode(&x); err != nil {
		return err
	}
	switch x := x.(type) {
	case nil:
		*v = Value{}
	case bool:
		*v = BoolValue(x)
	case string:
		*v = TextValue(x)
	case json.Number:
		if strings.ContainsAny(string(x), ".eE") {
			f, err := x.Float64()
			*v = FloatValue(f)
			return err
		}
		i, err := x.Int64()
		if err != nil {
			return fmt.Errorf("%s is out of range for INT", x)
		}
		*v = IntValue(i)
	default:
		return fmt.Errorf("a value must be null, a boolean, a number or a string")
	}
	return nil
}

// jsonResult is the wire form of a Result.
type jsonResult struct {
	Columns  []string  `json:"columns,omitempty"`
	Rows     [][]Value `json:"rows,omitempty"`
	Affected int       `json:"affected"`
	Message  string    `json:"message,omitempty"`
}

func (r *Result) MarshalJSON() ([]byte, error) { return json.Marshal(jsonResult(*r)) }
func (r *Result) UnmarshalJSON(b []byte) error { return json.Unmarshal(b, (*jsonResult)(r)) }

// Work packages a statement for the transaction engine. The reply is JSON.
func Work(st Stmt, args []Value) func(*mvcc.Tx) ([]byte, error) {
	return func(tx *mvcc.Tx) ([]byte, error) {
		r, err := Run(tx, st, args)
		if err != nil {
			return nil, err
		}
		return json.Marshal(r)
	}
}

// Format lays a result out as a text table.
func (r *Result) Format() string {
	if r.Columns == nil {
		if r.Message != "" {
			return r.Message + "\n"
		}
		return fmt.Sprintf("%d %s affected\n", r.Affected, plural(r.Affected))
	}
	width := make([]int, len(r.Columns))
	table := [][]string{r.Columns}
	for _, row := range r.Rows {
		cells := make([]string, len(row))
		for i, v := range row {
			cells[i] = strings.NewReplacer("\n", `\n`, "\r", `\r`, "\t", `\t`).Replace(v.String())
		}
		table = append(table, cells)
	}
	for _, row := range table {
		for i, c := range row {
			width[i] = max(width[i], len([]rune(c)))
		}
	}
	var b strings.Builder
	for n, row := range table {
		for i, c := range row {
			if i > 0 {
				b.WriteString(" | ")
			}
			b.WriteString(c)
			if i < len(row)-1 {
				b.WriteString(strings.Repeat(" ", width[i]-len([]rune(c))))
			}
		}
		b.WriteString("\n")
		if n == 0 {
			for i, w := range width {
				if i > 0 {
					b.WriteString("-+-")
				}
				b.WriteString(strings.Repeat("-", w))
			}
			b.WriteString("\n")
		}
	}
	fmt.Fprintf(&b, "(%d %s)\n", len(r.Rows), plural(len(r.Rows)))
	return b.String()
}

func plural(n int) string {
	if n == 1 {
		return "row"
	}
	return "rows"
}
