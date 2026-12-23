package sql

import (
	"cmp"
	"math"
	"strconv"
	"strings"
)

// Type is a column or expression type. Null is the type of a bare NULL.
type Type uint8

const (
	Null Type = iota
	Bool
	Int
	Float
	Text
)

func (t Type) String() string { return [...]string{"NULL", "BOOL", "INT", "FLOAT", "TEXT"}[t] }

func (t Type) numeric() bool { return t == Int || t == Float }

// Value is one SQL value. The zero value is NULL.
type Value struct {
	T Type
	B bool
	I int64
	F float64
	S string
}

func IntValue(i int64) Value     { return Value{T: Int, I: i} }
func FloatValue(f float64) Value { return Value{T: Float, F: f} }
func TextValue(s string) Value   { return Value{T: Text, S: s} }
func BoolValue(b bool) Value     { return Value{T: Bool, B: b} }

func (v Value) IsNull() bool { return v.T == Null }

// String formats the value for display. A float always looks like one.
func (v Value) String() string {
	switch v.T {
	case Bool:
		return strconv.FormatBool(v.B)
	case Int:
		return strconv.FormatInt(v.I, 10)
	case Float:
		s := strconv.FormatFloat(v.F, 'g', -1, 64)
		if !strings.ContainsAny(s, ".e") {
			s += ".0"
		}
		return s
	case Text:
		return v.S
	}
	return "NULL"
}

// literal formats the value as SQL source.
func (v Value) literal() string {
	if v.T == Text {
		return "'" + strings.ReplaceAll(v.S, "'", "''") + "'"
	}
	return strings.ToUpper(v.String())
}

// compare orders two non-null values of comparable types.
func compare(a, b Value) int {
	switch {
	case a.T == Int && b.T == Int:
		return cmp.Compare(a.I, b.I)
	case a.T == Int && b.T == Float:
		return compareIntFloat(a.I, b.F)
	case a.T == Float && b.T == Int:
		return -compareIntFloat(b.I, a.F)
	case a.T == Float:
		return cmp.Compare(a.F, b.F)
	case a.T == Text:
		return strings.Compare(a.S, b.S)
	}
	switch {
	case a.B == b.B:
		return 0
	case b.B:
		return -1
	}
	return 1
}

// compareIntFloat is exact, unlike converting the integer to a float, which
// loses precision above 2^53.
func compareIntFloat(i int64, f float64) int {
	switch {
	case f >= 1<<63:
		return -1
	case f < -1<<63:
		return 1
	}
	whole := math.Trunc(f)
	if c := cmp.Compare(i, int64(whole)); c != 0 {
		return c
	}
	return cmp.Compare(0, f-whole)
}

// sortCompare orders any two values, with NULL first.
func sortCompare(a, b Value) int {
	if a.IsNull() || b.IsNull() {
		return cmp.Compare(btoi(!a.IsNull()), btoi(!b.IsNull()))
	}
	return compare(a, b)
}

func btoi(b bool) int {
	if b {
		return 1
	}
	return 0
}

// convert changes v to type t if that loses nothing.
func convert(v Value, t Type) (Value, bool) {
	switch {
	case v.T == t || v.IsNull():
		return v, true
	case v.T == Int && t == Float:
		f := float64(v.I)
		return FloatValue(f), compareIntFloat(v.I, f) == 0
	case v.T == Float && t == Int:
		if v.F >= -1<<63 && v.F < 1<<63 && v.F == math.Trunc(v.F) {
			return IntValue(int64(v.F)), true
		}
	}
	return Value{}, false
}
