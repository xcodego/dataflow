package jsonsql

import (
	"fmt"
	"strconv"
	"unicode/utf8"
	"unsafe"
)

// scanner parses JSON from a byte slice into val trees.
// When keep != nil and top-level is true, object fields whose keys are not in
// keep are skipped without building a subtree (row-level prune).
type scanner struct {
	data []byte
	i    int
	keep map[string]struct{}
	ar   *arena
}

func decodeRoot(data []byte, keep map[string]struct{}) (rows []val, single bool, ar *arena, err error) {
	data = trimSpaceBytes(data)
	if len(data) == 0 {
		return nil, false, nil, fmt.Errorf("empty json input")
	}
	ar = getArena()
	sc := &scanner{data: data, keep: keep, ar: ar}
	switch data[0] {
	case '[':
		sc.i = 1
		sc.skipWS()
		for sc.i < len(sc.data) && sc.data[sc.i] != ']' {
			v, err := sc.parseValue(true)
			if err != nil {
				putArena(ar)
				return nil, false, nil, err
			}
			rows = append(rows, v)
			sc.skipWS()
			if sc.i < len(sc.data) && sc.data[sc.i] == ',' {
				sc.i++
				sc.skipWS()
			}
		}
		if sc.i >= len(sc.data) || sc.data[sc.i] != ']' {
			putArena(ar)
			return nil, false, nil, fmt.Errorf("expected ]")
		}
		sc.i++
		return rows, false, ar, nil
	case '{':
		obj, err := sc.parseObject(true)
		if err != nil {
			putArena(ar)
			return nil, false, nil, err
		}
		return []val{obj}, true, ar, nil
	default:
		putArena(ar)
		return nil, false, nil, fmt.Errorf("json root must be array or object")
	}
}

func (sc *scanner) skipWS() {
	for sc.i < len(sc.data) {
		c := sc.data[sc.i]
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' {
			sc.i++
			continue
		}
		return
	}
}

func (sc *scanner) parseValue(top bool) (val, error) {
	sc.skipWS()
	if sc.i >= len(sc.data) {
		return val{}, fmt.Errorf("unexpected end of json")
	}
	switch sc.data[sc.i] {
	case 'n':
		return sc.parseNull()
	case 't':
		return sc.parseTrue()
	case 'f':
		return sc.parseFalse()
	case '"':
		return sc.parseString()
	case '{':
		return sc.parseObject(top)
	case '[':
		return sc.parseArray()
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		return sc.parseNumber()
	default:
		return val{}, fmt.Errorf("unexpected json byte %q at %d", sc.data[sc.i], sc.i)
	}
}

func (sc *scanner) parseNull() (val, error) {
	if sc.i+4 <= len(sc.data) && string(sc.data[sc.i:sc.i+4]) == "null" {
		sc.i += 4
		return val{typ: TypeNull}, nil
	}
	return val{}, fmt.Errorf("invalid null")
}

func (sc *scanner) parseTrue() (val, error) {
	if sc.i+4 <= len(sc.data) && string(sc.data[sc.i:sc.i+4]) == "true" {
		sc.i += 4
		return val{typ: TypeBool, b: true}, nil
	}
	return val{}, fmt.Errorf("invalid true")
}

func (sc *scanner) parseFalse() (val, error) {
	if sc.i+5 <= len(sc.data) && string(sc.data[sc.i:sc.i+5]) == "false" {
		sc.i += 5
		return val{typ: TypeBool, b: false}, nil
	}
	return val{}, fmt.Errorf("invalid false")
}

func (sc *scanner) parseObject(top bool) (val, error) {
	// consume '{'
	sc.i++
	sc.skipWS()
	kvs := sc.ar.allocKV(8)
	for sc.i < len(sc.data) && sc.data[sc.i] != '}' {
		if sc.data[sc.i] != '"' {
			return val{}, fmt.Errorf("expected object key")
		}
		key, err := sc.readString()
		if err != nil {
			return val{}, err
		}
		sc.skipWS()
		if sc.i >= len(sc.data) || sc.data[sc.i] != ':' {
			return val{}, fmt.Errorf("expected :")
		}
		sc.i++
		sc.skipWS()

		if top && sc.keep != nil {
			if _, ok := sc.keep[key]; !ok {
				if err := sc.skipValue(); err != nil {
					return val{}, err
				}
				sc.skipWS()
				if sc.i < len(sc.data) && sc.data[sc.i] == ',' {
					sc.i++
					sc.skipWS()
				}
				continue
			}
		}

		v, err := sc.parseValue(false)
		if err != nil {
			return val{}, err
		}
		kvs = append(kvs, objKV{k: key, v: v})
		sc.skipWS()
		if sc.i < len(sc.data) && sc.data[sc.i] == ',' {
			sc.i++
			sc.skipWS()
		}
	}
	if sc.i >= len(sc.data) || sc.data[sc.i] != '}' {
		return val{}, fmt.Errorf("expected }")
	}
	sc.i++
	out := objectVal(kvs)
	out.ensureObjM()
	return out, nil
}

func (sc *scanner) parseArray() (val, error) {
	sc.i++ // '['
	sc.skipWS()
	arr := sc.ar.allocVal(8)
	for sc.i < len(sc.data) && sc.data[sc.i] != ']' {
		v, err := sc.parseValue(false)
		if err != nil {
			return val{}, err
		}
		arr = append(arr, v)
		sc.skipWS()
		if sc.i < len(sc.data) && sc.data[sc.i] == ',' {
			sc.i++
			sc.skipWS()
		}
	}
	if sc.i >= len(sc.data) || sc.data[sc.i] != ']' {
		return val{}, fmt.Errorf("expected ]")
	}
	sc.i++
	return arrayVal(arr), nil
}

func (sc *scanner) parseString() (val, error) {
	s, err := sc.readString()
	if err != nil {
		return val{}, err
	}
	return val{typ: TypeString, s: s}, nil
}

// readString consumes a JSON string (including quotes) and returns the unescaped value.
// When there are no escapes, the string borrows the input slice (zero-copy).
func (sc *scanner) readString() (string, error) {
	if sc.i >= len(sc.data) || sc.data[sc.i] != '"' {
		return "", fmt.Errorf("expected \"")
	}
	sc.i++
	start := sc.i
	hasEscape := false
	for sc.i < len(sc.data) {
		c := sc.data[sc.i]
		if c == '"' {
			end := sc.i
			sc.i++
			if !hasEscape {
				return b2s(sc.data[start:end]), nil
			}
			return unescapeJSONString(sc.data[start:end])
		}
		if c == '\\' {
			hasEscape = true
			sc.i++
			if sc.i >= len(sc.data) {
				return "", fmt.Errorf("truncated string escape")
			}
			sc.i++
			continue
		}
		if c < 0x20 {
			return "", fmt.Errorf("invalid control in string")
		}
		sc.i++
	}
	return "", fmt.Errorf("truncated string")
}

func unescapeJSONString(in []byte) (string, error) {
	var b []byte
	for i := 0; i < len(in); {
		c := in[i]
		if c != '\\' {
			if b == nil {
				i++
				continue
			}
			b = append(b, c)
			i++
			continue
		}
		if b == nil {
			b = make([]byte, 0, len(in))
			b = append(b, in[:i]...)
		}
		i++
		if i >= len(in) {
			return "", fmt.Errorf("truncated escape")
		}
		switch in[i] {
		case '"', '\\', '/':
			b = append(b, in[i])
			i++
		case 'b':
			b = append(b, '\b')
			i++
		case 'f':
			b = append(b, '\f')
			i++
		case 'n':
			b = append(b, '\n')
			i++
		case 'r':
			b = append(b, '\r')
			i++
		case 't':
			b = append(b, '\t')
			i++
		case 'u':
			if i+4 >= len(in) {
				return "", fmt.Errorf("bad unicode escape")
			}
			r, err := strconv.ParseUint(string(in[i+1:i+5]), 16, 16)
			if err != nil {
				return "", err
			}
			i += 5
			rr := rune(r)
			// surrogate pair
			if utf16IsHighSurrogate(rr) && i+5 < len(in) && in[i] == '\\' && in[i+1] == 'u' {
				r2, err := strconv.ParseUint(string(in[i+2:i+6]), 16, 16)
				if err == nil && utf16IsLowSurrogate(rune(r2)) {
					rr = utf16DecodeRune(rr, rune(r2))
					i += 6
				}
			}
			var tmp [utf8.UTFMax]byte
			n := utf8.EncodeRune(tmp[:], rr)
			b = append(b, tmp[:n]...)
		default:
			return "", fmt.Errorf("bad escape \\%c", in[i])
		}
	}
	if b == nil {
		return b2s(in), nil
	}
	return string(b), nil
}

func utf16IsHighSurrogate(r rune) bool { return r >= 0xD800 && r <= 0xDBFF }
func utf16IsLowSurrogate(r rune) bool  { return r >= 0xDC00 && r <= 0xDFFF }
func utf16DecodeRune(high, low rune) rune {
	return 0x10000 + (high-0xD800)<<10 + (low - 0xDC00)
}

func (sc *scanner) parseNumber() (val, error) {
	start := sc.i
	if sc.data[sc.i] == '-' {
		sc.i++
	}
	if sc.i >= len(sc.data) {
		return val{}, fmt.Errorf("invalid number")
	}
	if sc.data[sc.i] == '0' {
		sc.i++
	} else if sc.data[sc.i] >= '1' && sc.data[sc.i] <= '9' {
		for sc.i < len(sc.data) && sc.data[sc.i] >= '0' && sc.data[sc.i] <= '9' {
			sc.i++
		}
	} else {
		return val{}, fmt.Errorf("invalid number")
	}
	isFloat := false
	if sc.i < len(sc.data) && sc.data[sc.i] == '.' {
		isFloat = true
		sc.i++
		if sc.i >= len(sc.data) || sc.data[sc.i] < '0' || sc.data[sc.i] > '9' {
			return val{}, fmt.Errorf("invalid number")
		}
		for sc.i < len(sc.data) && sc.data[sc.i] >= '0' && sc.data[sc.i] <= '9' {
			sc.i++
		}
	}
	if sc.i < len(sc.data) && (sc.data[sc.i] == 'e' || sc.data[sc.i] == 'E') {
		isFloat = true
		sc.i++
		if sc.i < len(sc.data) && (sc.data[sc.i] == '+' || sc.data[sc.i] == '-') {
			sc.i++
		}
		if sc.i >= len(sc.data) || sc.data[sc.i] < '0' || sc.data[sc.i] > '9' {
			return val{}, fmt.Errorf("invalid number")
		}
		for sc.i < len(sc.data) && sc.data[sc.i] >= '0' && sc.data[sc.i] <= '9' {
			sc.i++
		}
	}
	raw := sc.data[start:sc.i]
	if !isFloat {
		if i, err := strconv.ParseInt(b2s(raw), 10, 64); err == nil {
			return val{typ: TypeInt, i: i}, nil
		}
	}
	f, err := strconv.ParseFloat(b2s(raw), 64)
	if err != nil {
		return val{}, err
	}
	return val{typ: TypeFloat, f: f}, nil
}

// skipValue advances past one JSON value without allocating a tree.
func (sc *scanner) skipValue() error {
	sc.skipWS()
	if sc.i >= len(sc.data) {
		return fmt.Errorf("unexpected end of json")
	}
	switch sc.data[sc.i] {
	case 'n':
		if sc.i+4 > len(sc.data) || b2s(sc.data[sc.i:sc.i+4]) != "null" {
			return fmt.Errorf("invalid null")
		}
		sc.i += 4
		return nil
	case 't':
		if sc.i+4 > len(sc.data) || b2s(sc.data[sc.i:sc.i+4]) != "true" {
			return fmt.Errorf("invalid true")
		}
		sc.i += 4
		return nil
	case 'f':
		if sc.i+5 > len(sc.data) || b2s(sc.data[sc.i:sc.i+5]) != "false" {
			return fmt.Errorf("invalid false")
		}
		sc.i += 5
		return nil
	case '"':
		_, err := sc.readString()
		return err
	case '{':
		sc.i++
		sc.skipWS()
		for sc.i < len(sc.data) && sc.data[sc.i] != '}' {
			if _, err := sc.readString(); err != nil {
				return err
			}
			sc.skipWS()
			if sc.i >= len(sc.data) || sc.data[sc.i] != ':' {
				return fmt.Errorf("expected :")
			}
			sc.i++
			if err := sc.skipValue(); err != nil {
				return err
			}
			sc.skipWS()
			if sc.i < len(sc.data) && sc.data[sc.i] == ',' {
				sc.i++
				sc.skipWS()
			}
		}
		if sc.i >= len(sc.data) || sc.data[sc.i] != '}' {
			return fmt.Errorf("expected }")
		}
		sc.i++
		return nil
	case '[':
		sc.i++
		sc.skipWS()
		for sc.i < len(sc.data) && sc.data[sc.i] != ']' {
			if err := sc.skipValue(); err != nil {
				return err
			}
			sc.skipWS()
			if sc.i < len(sc.data) && sc.data[sc.i] == ',' {
				sc.i++
				sc.skipWS()
			}
		}
		if sc.i >= len(sc.data) || sc.data[sc.i] != ']' {
			return fmt.Errorf("expected ]")
		}
		sc.i++
		return nil
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		_, err := sc.parseNumber()
		return err
	default:
		return fmt.Errorf("unexpected json byte %q", sc.data[sc.i])
	}
}

func trimSpaceBytes(b []byte) []byte {
	start, end := 0, len(b)
	for start < end {
		c := b[start]
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' {
			start++
			continue
		}
		break
	}
	for end > start {
		c := b[end-1]
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' {
			end--
			continue
		}
		break
	}
	return b[start:end]
}

func b2s(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	return unsafe.String(unsafe.SliceData(b), len(b))
}
