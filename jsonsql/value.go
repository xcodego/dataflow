package jsonsql

import (
	"strconv"
	"strings"
)

// Type is the dynamic JSON / SQL value kind.
type Type int

const (
	TypeNull Type = iota
	TypeBool
	TypeInt
	TypeFloat
	TypeString
	TypeArray
	TypeObject
)

// Value is the UDF-visible value interface.
type Value interface {
	IsNull() bool
	Type() Type
	Bool() (bool, bool)
	Int() (int64, bool)
	Float() (float64, bool)
	String() (string, bool)
	Get(path ...string) Value
}

// val is the internal tagged value (also satisfies Value).
type val struct {
	typ  Type
	b    bool
	i    int64
	f    float64
	s    string
	arr  []val
	obj  []objKV
	objM map[string]int // name -> index in obj; built lazily
}

type objKV struct {
	k string
	v val
}

func Null() Value               { return val{typ: TypeNull} }
func Bool(v bool) Value         { return val{typ: TypeBool, b: v} }
func Int(v int64) Value         { return val{typ: TypeInt, i: v} }
func Float(v float64) Value     { return val{typ: TypeFloat, f: v} }
func String(v string) Value     { return val{typ: TypeString, s: v} }
func arrayVal(a []val) val      { return val{typ: TypeArray, arr: a} }
func objectVal(kvs []objKV) val { return val{typ: TypeObject, obj: kvs} }

func (v val) IsNull() bool { return v.typ == TypeNull }
func (v val) Type() Type   { return v.typ }

func (v val) Bool() (bool, bool) {
	if v.typ != TypeBool {
		return false, false
	}
	return v.b, true
}

func (v val) Int() (int64, bool) {
	switch v.typ {
	case TypeInt:
		return v.i, true
	case TypeFloat:
		return int64(v.f), true
	default:
		return 0, false
	}
}

func (v val) Float() (float64, bool) {
	switch v.typ {
	case TypeFloat:
		return v.f, true
	case TypeInt:
		return float64(v.i), true
	default:
		return 0, false
	}
}

func (v val) String() (string, bool) {
	if v.typ != TypeString {
		return "", false
	}
	return v.s, true
}

func (v val) Get(path ...string) Value {
	cur := v
	for _, p := range path {
		if cur.typ != TypeObject {
			return val{typ: TypeNull}
		}
		next, ok := cur.objGet(p)
		if !ok {
			return val{typ: TypeNull}
		}
		cur = next
	}
	return cur
}

func (v *val) ensureObjM() {
	if v.objM != nil {
		return
	}
	v.objM = make(map[string]int, len(v.obj))
	for i, kv := range v.obj {
		v.objM[kv.k] = i
	}
}

func (v val) objGet(key string) (val, bool) {
	if v.objM != nil {
		i, ok := v.objM[key]
		if !ok {
			return val{}, false
		}
		return v.obj[i].v, true
	}
	for _, kv := range v.obj {
		if kv.k == key {
			return kv.v, true
		}
	}
	return val{}, false
}

func asVal(v Value) val {
	if v == nil {
		return val{typ: TypeNull}
	}
	if x, ok := v.(val); ok {
		return x
	}
	// defensive: rebuild from interface
	switch v.Type() {
	case TypeBool:
		b, _ := v.Bool()
		return val{typ: TypeBool, b: b}
	case TypeInt:
		i, _ := v.Int()
		return val{typ: TypeInt, i: i}
	case TypeFloat:
		f, _ := v.Float()
		return val{typ: TypeFloat, f: f}
	case TypeString:
		s, _ := v.String()
		return val{typ: TypeString, s: s}
	default:
		return val{typ: TypeNull}
	}
}

func (v val) asBool3() (truth bool, known bool) {
	switch v.typ {
	case TypeNull:
		return false, false
	case TypeBool:
		return v.b, true
	case TypeInt:
		return v.i != 0, true
	case TypeFloat:
		return v.f != 0, true
	case TypeString:
		return v.s != "" && v.s != "0", true
	case TypeArray:
		return len(v.arr) > 0, true
	case TypeObject:
		return len(v.obj) > 0, true
	default:
		return false, false
	}
}

func (v val) toString() (string, bool) {
	switch v.typ {
	case TypeNull:
		return "", false
	case TypeBool:
		if v.b {
			return "1", true
		}
		return "0", true
	case TypeInt:
		return strconv.FormatInt(v.i, 10), true
	case TypeFloat:
		return strconv.FormatFloat(v.f, 'f', -1, 64), true
	case TypeString:
		return v.s, true
	default:
		return "", false
	}
}

func (v val) asNumber() (float64, bool) {
	switch v.typ {
	case TypeInt:
		return float64(v.i), true
	case TypeFloat:
		return v.f, true
	case TypeString:
		f, err := strconv.ParseFloat(strings.TrimSpace(v.s), 64)
		if err != nil {
			return 0, false
		}
		return f, true
	case TypeBool:
		if v.b {
			return 1, true
		}
		return 0, true
	default:
		return 0, false
	}
}

func pathGet(root val, segs []pathSeg) val {
	cur := root
	for _, s := range segs {
		if s.kind == pathKey {
			if cur.typ != TypeObject {
				return val{typ: TypeNull}
			}
			next, ok := cur.objGet(s.key)
			if !ok {
				return val{typ: TypeNull}
			}
			cur = next
			continue
		}
		if cur.typ != TypeArray || s.idx < 0 || s.idx >= len(cur.arr) {
			return val{typ: TypeNull}
		}
		cur = cur.arr[s.idx]
	}
	return cur
}

type pathSeg struct {
	kind byte // pathKey | pathIdx
	key  string
	idx  int
}

const (
	pathKey byte = 0
	pathIdx byte = 1
)
