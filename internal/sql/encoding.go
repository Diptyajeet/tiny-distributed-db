package sql

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
)

var errEncoding = errors.New("sql: corrupt row or key encoding")

// Key encoding preserves order: comparing encoded keys as bytes gives the same
// result as comparing the values. Each value starts with a tag, NULL being the
// lowest, and no encoding is a prefix of another.
const (
	tagNull  = 0x01
	tagBool  = 0x02
	tagInt   = 0x03
	tagFloat = 0x04
	tagText  = 0x05
)

func encodeKey(b []byte, v Value) []byte {
	switch v.T {
	case Bool:
		return append(b, tagBool, byte(btoi(v.B)))
	case Int: // flipping the sign bit puts negatives first
		return binary.BigEndian.AppendUint64(append(b, tagInt), uint64(v.I)^1<<63)
	case Float:
		f := v.F
		if f == 0 {
			f = 0 // -0 and 0 are equal and must encode the same
		}
		u := math.Float64bits(f)
		if u>>63 == 1 {
			u = ^u // larger magnitudes sort lower among negatives
		} else {
			u ^= 1 << 63
		}
		return binary.BigEndian.AppendUint64(append(b, tagFloat), u)
	case Text: // 0x00 becomes 0x00 0xff, and 0x00 0x01 ends the string
		b = append(b, tagText)
		s := v.S
		for i := 0; i < len(s); i++ {
			b = append(b, s[i])
			if s[i] == 0 {
				b = append(b, 0xff)
			}
		}
		return append(b, 0, 1)
	}
	return append(b, tagNull)
}

func decodeKey(b []byte) (v Value, rest []byte, err error) {
	if len(b) == 0 {
		return v, nil, errEncoding
	}
	tag := b[0]
	b = b[1:]
	switch tag {
	case tagNull:
		return Value{}, b, nil
	case tagBool:
		if len(b) >= 1 && b[0] <= 1 {
			return BoolValue(b[0] == 1), b[1:], nil
		}
	case tagInt:
		if len(b) >= 8 {
			return IntValue(int64(binary.BigEndian.Uint64(b) ^ 1<<63)), b[8:], nil
		}
	case tagFloat:
		if len(b) >= 8 {
			u := binary.BigEndian.Uint64(b)
			if u>>63 == 1 {
				u ^= 1 << 63
			} else {
				u = ^u
			}
			return FloatValue(math.Float64frombits(u)), b[8:], nil
		}
	case tagText:
		var s []byte
		for {
			i := bytes.IndexByte(b, 0)
			if i < 0 || i+1 >= len(b) {
				return v, nil, errEncoding
			}
			s = append(s, b[:i]...)
			end := b[i+1]
			b = b[i+2:]
			if end == 1 {
				return TextValue(string(s)), b, nil
			} else if end != 0xff {
				return v, nil, errEncoding
			}
			s = append(s, 0)
		}
	}
	return v, nil, errEncoding
}

// prefixEnd returns the first key after every key that starts with p.
func prefixEnd(p []byte) []byte {
	end := bytes.Clone(p)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i]++; end[i] != 0 {
			return end[:i+1]
		}
	}
	return nil
}

func encodeRow(row []Value) []byte {
	var b []byte
	for _, v := range row {
		b = append(b, byte(v.T))
		switch v.T {
		case Bool:
			b = append(b, byte(btoi(v.B)))
		case Int:
			b = binary.AppendVarint(b, v.I)
		case Float:
			b = binary.LittleEndian.AppendUint64(b, math.Float64bits(v.F))
		case Text:
			b = binary.AppendUvarint(b, uint64(len(v.S)))
			b = append(b, v.S...)
		}
	}
	return b
}

func decodeRow(b []byte, row []Value) error {
	for i := range row {
		if len(b) == 0 {
			return errEncoding
		}
		t := Type(b[0])
		b = b[1:]
		switch t {
		case Null:
			row[i] = Value{}
		case Bool:
			if len(b) < 1 {
				return errEncoding
			}
			row[i], b = BoolValue(b[0] == 1), b[1:]
		case Int:
			v, n := binary.Varint(b)
			if n <= 0 {
				return errEncoding
			}
			row[i], b = IntValue(v), b[n:]
		case Float:
			if len(b) < 8 {
				return errEncoding
			}
			row[i], b = FloatValue(math.Float64frombits(binary.LittleEndian.Uint64(b))), b[8:]
		case Text:
			l, n := binary.Uvarint(b)
			if n <= 0 || uint64(len(b)-n) < l {
				return errEncoding
			}
			row[i], b = TextValue(string(b[n:n+int(l)])), b[n+int(l):]
		default:
			return errEncoding
		}
	}
	if len(b) != 0 {
		return errEncoding
	}
	return nil
}
