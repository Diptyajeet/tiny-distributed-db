package sql

import (
	"errors"
	"flag"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/Diptyajeet/tiny-distributed-db/internal/mvcc"
	"github.com/Diptyajeet/tiny-distributed-db/internal/storage"
)

// testDB runs SQL on one store, standing in for the replicated log.
type testDB struct {
	db    *storage.DB
	s     *mvcc.Store
	index uint64
}

func newDB(t testing.TB) *testDB {
	db, err := storage.Open("db", storage.Options{FS: storage.NewMemFS(), Inline: true, MemtableBytes: 32 << 10, BloomPrefix: mvcc.BloomPrefix})
	if err != nil {
		t.Fatal(err)
	}
	s, _ := mvcc.Open(db)
	return &testDB{db: db, s: s}
}

func (d *testDB) commit(tx *mvcc.Tx) error {
	tx.Release()
	if tx.ReadOnly() {
		return nil
	}
	d.index++
	b := &storage.Batch{}
	r, err := d.s.Apply(d.index, tx.Txn(0, 0, nil).Encode(), b)
	if err != nil {
		return err
	}
	return errors.Join(d.db.Write(b, false), r.(mvcc.Result).Err())
}

func run(tx *mvcc.Tx, src string, args ...Value) (*Result, error) {
	st, err := Parse(src)
	if err != nil {
		return nil, err
	}
	m := tx.Mark()
	r, err := Run(tx, st, args)
	if err != nil {
		tx.Undo(m)
	}
	return r, err
}

func (d *testDB) exec(src string, args ...Value) (*Result, error) {
	tx := d.s.Begin(d.index)
	tx.TrackReads = true
	r, err := run(tx, src, args...)
	if err != nil {
		tx.Release()
		return nil, err
	}
	return r, d.commit(tx)
}

func (d *testDB) must(t testing.TB, src string, args ...Value) *Result {
	t.Helper()
	r, err := d.exec(src, args...)
	if err != nil {
		t.Fatalf("%s\n  %v", src, err)
	}
	return r
}

func format(r *Result) string {
	switch {
	case r.Columns != nil:
		var b strings.Builder
		b.WriteString(strings.Join(r.Columns, " | ") + "\n")
		for _, row := range r.Rows {
			for i, v := range row {
				if i > 0 {
					b.WriteString(" | ")
				}
				b.WriteString(v.String())
			}
			b.WriteString("\n")
		}
		return b.String()
	case r.Message != "":
		return "ok: " + r.Message + "\n"
	}
	return fmt.Sprintf("ok: %d rows\n", r.Affected)
}

var update = flag.Bool("update", false, "rewrite expected output in testdata")

// TestFiles runs testdata/*.sql. Each statement ends with a line "----",
// followed by its expected output and a blank line.
func TestFiles(t *testing.T) {
	files, _ := filepath.Glob("testdata/*.sql")
	if len(files) < 5 {
		t.Fatal("test files are missing")
	}
	for _, f := range files {
		t.Run(filepath.Base(f), func(t *testing.T) {
			raw, err := os.ReadFile(f)
			if err != nil {
				t.Fatal(err)
			}
			d := newDB(t)
			var out strings.Builder
			for _, c := range strings.Split(strings.TrimSpace(strings.ReplaceAll(string(raw), "\r\n", "\n")), "\n\n") {
				src, want, ok := strings.Cut(c+"\n", "\n----\n")
				if !ok && !*update {
					t.Fatalf("no ---- after:\n%s", c)
				}
				src = strings.TrimRight(src, "\n")
				r, err := d.exec(src)
				got := ""
				if err != nil {
					got = "error: " + err.Error() + "\n"
				} else {
					got = format(r)
				}
				if got != want && !*update {
					t.Errorf("%s\n--- got\n%s--- want\n%s", src, got, want)
				}
				out.WriteString(src + "\n----\n" + got + "\n")
			}
			if *update {
				os.WriteFile(f, []byte(strings.TrimSuffix(out.String(), "\n")), 0o644)
			}
		})
	}
}

// TestIndexedQueriesMatchFullScans runs random queries against two tables with
// the same rows, one heavily indexed and one with only a primary key.
func TestIndexedQueriesMatchFullScans(t *testing.T) {
	r := rand.New(rand.NewSource(11))
	d := newDB(t)
	cols := "(id INT PRIMARY KEY, a INT, b INT, f FLOAT, s TEXT, ok BOOL)"
	d.must(t, "CREATE TABLE plain "+cols)
	d.must(t, "CREATE TABLE fast "+cols)
	for i, on := range []string{"a", "b, a", "f", "s, b", "ok, f", "a, s, f"} {
		if i == 3 { // half of the indexes are built over existing rows
			for id := range 150 {
				insertBoth(t, d, r, id)
			}
		}
		d.must(t, fmt.Sprintf("CREATE INDEX i%d ON fast (%s)", i, on))
	}
	for id := 150; id < 260; id++ {
		insertBoth(t, d, r, id)
	}
	lit := func(c string) string {
		if r.Intn(12) == 0 {
			return "NULL"
		}
		switch c {
		case "id":
			return fmt.Sprint(r.Intn(280))
		case "a", "b":
			if r.Intn(5) == 0 { // mixed numeric types must not confuse the index
				return []string{"2.5", "3.0", "-0.5", "1e30", "9007199254740993"}[r.Intn(5)]
			}
			return fmt.Sprint(r.Intn(8) - 2)
		case "f":
			if r.Intn(3) == 0 {
				return []string{"1", "9007199254740993", "0", "-0.0"}[r.Intn(4)]
			}
			return fmt.Sprintf("%.1f", float64(r.Intn(40)-10)/4)
		case "s":
			return "'" + []string{"", "x", "xy", "y", "é"}[r.Intn(5)] + "'"
		}
		return []string{"TRUE", "FALSE"}[r.Intn(2)]
	}
	names := []string{"id", "a", "b", "f", "s", "ok"}
	pred := func(q string) string {
		c := names[r.Intn(len(names))]
		switch r.Intn(8) {
		case 0:
			return q + c + " IS NULL"
		case 1:
			return fmt.Sprintf("%s%s BETWEEN %s AND %s", q, c, lit(c), lit(c))
		case 2:
			return fmt.Sprintf("(%s%s = %s OR %sa = %s)", q, c, lit(c), q, lit("a"))
		case 3:
			return fmt.Sprintf("%s %s %s%s", lit(c), []string{"<", ">=", "="}[r.Intn(3)], q, c)
		}
		return fmt.Sprintf("%s%s %s %s", q, c, []string{"=", "=", "<", "<=", ">", ">=", "<>"}[r.Intn(7)], lit(c))
	}
	where := func(q string) string {
		var ps []string
		for range 1 + r.Intn(3) {
			ps = append(ps, pred(q))
		}
		return strings.Join(ps, " AND ")
	}
	indexed, nonEmpty := 0, 0
	compareBoth := func(q string) {
		t.Helper()
		run := func(tab string) []string {
			var out []string
			for _, row := range d.must(t, strings.ReplaceAll(q, "@", tab)).Rows {
				out = append(out, fmt.Sprint(row))
			}
			slices.Sort(out)
			return out
		}
		slow, fast := run("plain"), run("fast")
		if !slices.Equal(slow, fast) {
			t.Fatalf("%s\nfull scan: %d rows %v\nindexed:   %d rows %v\n%s", q, len(slow), slow, len(fast), fast, format(d.must(t, "EXPLAIN "+strings.ReplaceAll(q, "@", "fast"))))
		}
		if len(slow) > 0 {
			nonEmpty++
		}
		if p := format(d.must(t, "EXPLAIN "+strings.ReplaceAll(q, "@", "fast"))); strings.Contains(p, "using i") {
			indexed++
		}
	}
	for i := range 4000 {
		switch {
		case i%5 == 0:
			j := []string{"JOIN", "LEFT JOIN"}[r.Intn(2)]
			k := names[1+r.Intn(4)]
			compareBoth(fmt.Sprintf("SELECT x.id, y.id FROM @ x %s @ y ON x.%s = y.%s AND %s WHERE %s", j, k, k, pred("y."), where([]string{"x.", "y."}[r.Intn(2)])))
		case i%5 == 1:
			// With a total order, LIMIT must pick the same rows.
			compareBoth(fmt.Sprintf("SELECT * FROM @ WHERE %s ORDER BY %s, id LIMIT %d OFFSET %d", where(""), names[r.Intn(6)], r.Intn(20), r.Intn(5)))
		case i%50 == 2:
			w := where("")
			set := fmt.Sprintf("SET a = a + 1, s = %s", lit("s"))
			for _, tab := range []string{"plain", "fast"} {
				d.must(t, "UPDATE "+tab+" "+set+" WHERE "+w)
			}
			compareBoth("SELECT * FROM @")
		case i%200 == 3:
			w := where("")
			for _, tab := range []string{"plain", "fast"} {
				d.must(t, "DELETE FROM "+tab+" WHERE id % 7 = 3 AND "+w)
			}
			compareBoth("SELECT * FROM @")
		default:
			compareBoth("SELECT * FROM @ WHERE " + where(""))
		}
	}
	if indexed < 1500 || nonEmpty < 1000 {
		t.Fatalf("weak test: %d queries used an index, %d returned rows", indexed, nonEmpty)
	}
}

func insertBoth(t *testing.T, d *testDB, r *rand.Rand, id int) {
	maybe := func(v Value) Value {
		if r.Intn(8) == 0 {
			return Value{}
		}
		return v
	}
	args := []Value{IntValue(int64(id)), maybe(IntValue(int64(r.Intn(8) - 2))), maybe(IntValue(int64(r.Intn(8) - 2))),
		maybe(FloatValue(float64(r.Intn(40)-10) / 4)), maybe(TextValue([]string{"", "x", "xy", "y", "é"}[r.Intn(5)])), maybe(BoolValue(r.Intn(2) == 0))}
	for _, tab := range []string{"plain", "fast"} {
		d.must(t, "INSERT INTO "+tab+" VALUES (?, ?, ?, ?, ?, ?)", args...)
	}
}

func TestUniqueHoldsUnderConcurrency(t *testing.T) {
	d := newDB(t)
	d.must(t, "CREATE TABLE u (id INT PRIMARY KEY, email TEXT UNIQUE)")
	d.must(t, "INSERT INTO u VALUES (0, 'taken')")
	begin := func(stmts ...string) *mvcc.Tx {
		tx := d.s.Begin(d.index)
		for _, s := range stmts {
			if _, err := run(tx, s); err != nil {
				t.Fatal(err)
			}
		}
		return tx
	}
	a := begin("INSERT INTO u VALUES (1, 'x')")
	b := begin("INSERT INTO u VALUES (2, 'x')") // cannot see a's row
	if err := d.commit(a); err != nil {
		t.Fatal(err)
	}
	if err := d.commit(b); !errors.Is(err, mvcc.ErrConflict) {
		t.Fatalf("two rows with one unique value were committed: %v", err)
	}
	// Freeing a value and taking it concurrently must also conflict.
	a = begin("DELETE FROM u WHERE id = 1")
	b = begin("UPDATE u SET email = 'y' WHERE id = 1", "INSERT INTO u VALUES (3, 'x')")
	if err := d.commit(a); err != nil {
		t.Fatal(err)
	}
	if err := d.commit(b); !errors.Is(err, mvcc.ErrConflict) {
		t.Fatal(err)
	}
}

func TestSchemaChangeConflictsWithWrites(t *testing.T) {
	for _, ddl := range []string{"CREATE INDEX iv ON t (v)", "DROP TABLE t"} {
		for _, ddlFirst := range []bool{true, false} {
			d := newDB(t)
			d.must(t, "CREATE TABLE t (id INT PRIMARY KEY, v INT)")
			d.must(t, "INSERT INTO t VALUES (1, 1)")
			a, b := d.s.Begin(d.index), d.s.Begin(d.index)
			if _, err := run(a, ddl); err != nil {
				t.Fatal(err)
			}
			if _, err := run(b, "INSERT INTO t VALUES (2, 2)"); err != nil {
				t.Fatal(err)
			}
			if !ddlFirst {
				a, b = b, a
			}
			if err := d.commit(a); err != nil {
				t.Fatal(err)
			}
			if err := d.commit(b); !errors.Is(err, mvcc.ErrConflict) {
				t.Fatalf("%s, first=%v: %v; the index would miss a row", ddl, ddlFirst, err)
			}
		}
	}
}

func TestDropRemovesEverything(t *testing.T) {
	d := newDB(t)
	d.must(t, "CREATE TABLE t (id INT PRIMARY KEY, v INT UNIQUE)")
	for i := range 50 {
		d.must(t, "INSERT INTO t VALUES (?, ?)", IntValue(int64(i)), IntValue(int64(i)))
	}
	tx := d.s.Begin(d.index)
	for _, s := range []string{"INSERT INTO t VALUES (100, 100)", "UPDATE t SET v = 200 WHERE id = 1", "DROP TABLE t", "CREATE TABLE t (id INT PRIMARY KEY)"} {
		if _, err := run(tx, s); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.commit(tx); err != nil {
		t.Fatal(err)
	}
	tx = d.s.Begin(d.index)
	n := 0
	tx.Scan([]byte("t"), []byte("u"), func(_, _ []byte) (bool, error) { n++; return true, nil })
	if n != 0 {
		t.Fatalf("%d keys of a dropped table remain", n)
	}
}

func TestStatementIsAtomic(t *testing.T) {
	d := newDB(t)
	d.must(t, "CREATE TABLE t (id INT PRIMARY KEY)")
	tx := d.s.Begin(d.index)
	run(tx, "INSERT INTO t VALUES (1)")
	if _, err := run(tx, "INSERT INTO t VALUES (2), (3), (1)"); err == nil {
		t.Fatal("duplicate accepted")
	}
	if err := d.commit(tx); err != nil {
		t.Fatal(err)
	}
	if r := d.must(t, "SELECT COUNT(*) FROM t"); r.Rows[0][0].I != 1 {
		t.Fatalf("a failed INSERT left rows behind: %v", r.Rows)
	}
}

func FuzzParser(f *testing.F) {
	for _, s := range []string{
		"SELECT a, b.* FROM t AS b LEFT JOIN c ON a = c.d WHERE x IS NOT NULL AND y BETWEEN 1 AND 2 GROUP BY 1 HAVING COUNT(DISTINCT z) > 1 ORDER BY 1 DESC LIMIT 5 OFFSET ?",
		"INSERT INTO t (a, \"b c\") VALUES (1, 'it''s'), (-9223372036854775808, NULL)",
		"CREATE TABLE IF NOT EXISTS t (a INT PRIMARY KEY, b TEXT NOT NULL UNIQUE, UNIQUE (a, b))",
		"UPDATE t SET a = a + 1 WHERE NOT b LIKE 'x%' -- c", "SELECT 1 /* x */ ; ;", "SELECT ((((1))))", "SELECT a = b = c", "SELECT - - 1.5e3",
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, src string) {
		stmts, err := ParseAll(src)
		if err != nil {
			var e *Error
			if !errors.As(err, &e) || e.Pos.Line < 1 || e.Pos.Col < 1 || e.Msg == "" {
				t.Fatalf("error without a position: %v", err)
			}
			return
		}
		// Printing an expression and parsing it again must change nothing.
		for _, st := range stmts {
			sel, ok := st.(*Select)
			if !ok {
				continue
			}
			for _, it := range sel.Items {
				if it.Expr == nil {
					continue
				}
				text := it.Expr.String()
				again, err := Parse("SELECT " + text)
				if err != nil {
					if strings.Contains(err.Error(), "too deeply") {
						continue // printing adds parentheses
					}
					t.Fatalf("%q printed as %q: %v", src, text, err)
				}
				if got := again.(*Select).Items[0].Expr; got == nil || got.String() != text {
					t.Fatalf("%q printed as %q, then as %v", src, text, got)
				}
			}
		}
	})
}

func FuzzKeyOrder(f *testing.F) {
	f.Add(int64(1), int64(-1), 1.5, -2.5, "a", "a\x00", uint8(0))
	f.Add(int64(math.MinInt64), int64(math.MaxInt64), math.Inf(-1), 0.0, "", "\x00", uint8(1))
	f.Add(int64(0), int64(0), math.Copysign(0, -1), 0.0, "\xff", "\x00\xff", uint8(2))
	f.Fuzz(func(t *testing.T, i1, i2 int64, f1, f2 float64, s1, s2 string, mode uint8) {
		if math.IsNaN(f1) || math.IsNaN(f2) {
			return
		}
		pairs := [][2]Value{{IntValue(i1), IntValue(i2)}, {FloatValue(f1), FloatValue(f2)}, {TextValue(s1), TextValue(s2)},
			{BoolValue(mode&1 == 0), BoolValue(mode&2 == 0)}, {Value{}, IntValue(i2)}}
		for _, p := range pairs {
			a, b := encodeKey(nil, p[0]), encodeKey(nil, p[1])
			if got, want := strings.Compare(string(a), string(b)), sortCompare(p[0], p[1]); got != want {
				t.Fatalf("%v and %v: encoded order %d, value order %d", p[0], p[1], got, want)
			}
			back, rest, err := decodeKey(append(slices.Clone(a), "tail"...))
			if err != nil || string(rest) != "tail" || sortCompare(back, p[0]) != 0 || back.T != p[0].T {
				t.Fatalf("%v decoded as %v, %q, %v", p[0], back, rest, err)
			}
			// Composite keys must compare column by column.
			ta, tb := encodeKey(a, IntValue(1)), encodeKey(b, IntValue(0))
			if want := sortCompare(p[0], p[1]); want != 0 && strings.Compare(string(ta), string(tb)) != want {
				t.Fatalf("composite order is wrong for %v and %v", p[0], p[1])
			}
		}
		row := []Value{IntValue(i1), FloatValue(f1), TextValue(s1), {}, BoolValue(mode&1 == 0)}
		out := make([]Value, len(row))
		if err := decodeRow(encodeRow(row), out); err != nil || !slices.Equal(row, out) {
			t.Fatalf("row %v decoded as %v, %v", row, out, err)
		}
	})
}

func TestCompareIntFloatIsExact(t *testing.T) {
	for _, c := range []struct {
		i    int64
		f    float64
		want int
	}{{1<<53 + 1, 1 << 53, 1}, {math.MaxInt64, 1 << 63, -1}, {math.MinInt64, -1 << 63, 0}, {2, 2.5, -1}, {-2, -2.5, 1}, {3, 3, 0}} {
		if got := compareIntFloat(c.i, c.f); got != c.want {
			t.Errorf("compare(%d, %g) = %d, want %d", c.i, c.f, got, c.want)
		}
	}
}
