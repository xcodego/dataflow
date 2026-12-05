package jsonsql

import (
	"bytes"
	"strconv"
	"sync"
)

var evalPool = sync.Pool{
	New: func() any {
		return &evalCtx{stack: make([]val, 0, 32), args: make([]Value, 0, 8)}
	},
}

func encodeRoot(rows []val, single bool, w *bytes.Buffer) error {
	if single {
		if len(rows) == 0 {
			w.WriteString("null")
			return nil
		}
		return encodeVal(rows[0], w)
	}
	w.WriteByte('[')
	for i, r := range rows {
		if i > 0 {
			w.WriteByte(',')
		}
		if err := encodeVal(r, w); err != nil {
			return err
		}
	}
	w.WriteByte(']')
	return nil
}

func encodeVal(v val, w *bytes.Buffer) error {
	switch v.typ {
	case TypeNull:
		w.WriteString("null")
	case TypeBool:
		if v.b {
			w.WriteString("true")
		} else {
			w.WriteString("false")
		}
	case TypeInt:
		var tmp [32]byte
		w.Write(strconv.AppendInt(tmp[:0], v.i, 10))
	case TypeFloat:
		var tmp [64]byte
		w.Write(strconv.AppendFloat(tmp[:0], v.f, 'f', -1, 64))
	case TypeString:
		appendJSONString(w, v.s)
	case TypeArray:
		w.WriteByte('[')
		for i, e := range v.arr {
			if i > 0 {
				w.WriteByte(',')
			}
			if err := encodeVal(e, w); err != nil {
				return err
			}
		}
		w.WriteByte(']')
	case TypeObject:
		w.WriteByte('{')
		for i, kv := range v.obj {
			if i > 0 {
				w.WriteByte(',')
			}
			appendJSONString(w, kv.k)
			w.WriteByte(':')
			if err := encodeVal(kv.v, w); err != nil {
				return err
			}
		}
		w.WriteByte('}')
	default:
		w.WriteString("null")
	}
	return nil
}

// appendJSONString writes a JSON-encoded string (with quotes) to w.
func appendJSONString(w *bytes.Buffer, s string) {
	w.WriteByte('"')
	start := 0
	for i := 0; i < len(s); {
		c := s[i]
		if c >= 0x20 && c != '"' && c != '\\' {
			i++
			continue
		}
		if start < i {
			w.WriteString(s[start:i])
		}
		switch c {
		case '"':
			w.WriteString(`\"`)
		case '\\':
			w.WriteString(`\\`)
		case '\b':
			w.WriteString(`\b`)
		case '\f':
			w.WriteString(`\f`)
		case '\n':
			w.WriteString(`\n`)
		case '\r':
			w.WriteString(`\r`)
		case '\t':
			w.WriteString(`\t`)
		default:
			// control char < 0x20
			const hex = "0123456789abcdef"
			w.WriteByte('\\')
			w.WriteByte('u')
			w.WriteByte('0')
			w.WriteByte('0')
			w.WriteByte(hex[c>>4])
			w.WriteByte(hex[c&0xf])
		}
		i++
		start = i
	}
	if start < len(s) {
		w.WriteString(s[start:])
	}
	w.WriteByte('"')
}

var bufPool = sync.Pool{
	New: func() any { return new(bytes.Buffer) },
}

func runPlan(cp *compiledPlan, in []byte) ([]byte, error) {
	rows, single, ar, err := decodeRoot(in, cp.keepKeys)
	if err != nil {
		return nil, err
	}
	defer putArena(ar)

	outRows, skippedNonObj := runPlanMaybeParallel(cp, rows)
	if skippedNonObj > 0 {
		logWarn("jsonsql skipped non-object rows", skippedNonObj, cp.hash)
	}

	buf := bufPool.Get().(*bytes.Buffer)
	buf.Reset()
	if cap(buf.Bytes()) < len(in) {
		buf.Grow(len(in))
	}
	defer bufPool.Put(buf)

	if single {
		if len(outRows) == 0 {
			buf.WriteString("null")
		} else if err := encodeVal(outRows[0], buf); err != nil {
			return nil, err
		}
	} else {
		if err := encodeRoot(outRows, false, buf); err != nil {
			return nil, err
		}
	}
	out := make([]byte, buf.Len())
	copy(out, buf.Bytes())
	return out, nil
}

func projectRow(cp *compiledPlan, ec *evalCtx, row val) val {
	// SELECT * only
	if len(cp.aliases) == 1 && cp.aliases[0] == "*" && cp.star {
		return row
	}
	kvs := make([]objKV, 0, len(cp.aliases))
	for i, alias := range cp.aliases {
		if alias == "*" {
			// merge all fields from row
			for _, kv := range row.obj {
				kvs = append(kvs, kv)
			}
			continue
		}
		ec.reset(row)
		v := evalExpr(&cp.proj[i], cp, ec)
		kvs = append(kvs, objKV{k: alias, v: v})
	}
	out := objectVal(kvs)
	out.ensureObjM()
	return out
}

// referencedPaths collects path segments for on-demand extraction (M2/M3).
func (cp *compiledPlan) referencedPaths() [][]pathSeg {
	var all [][]pathSeg
	add := func(ce *compiledExpr) {
		if ce == nil {
			return
		}
		all = append(all, ce.paths...)
	}
	add(cp.where)
	for i := range cp.proj {
		add(&cp.proj[i])
	}
	return all
}
