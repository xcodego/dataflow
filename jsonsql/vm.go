package jsonsql

import (
	"math"
	"strconv"
	"strings"
)

type evalCtx struct {
	row   val
	stack []val
	args  []Value // reused for UDF calls
}

func (e *evalCtx) reset(row val) {
	e.row = row
	e.stack = e.stack[:0]
}

func (e *evalCtx) push(v val) { e.stack = append(e.stack, v) }
func (e *evalCtx) pop() val {
	n := len(e.stack)
	v := e.stack[n-1]
	e.stack = e.stack[:n-1]
	return v
}
func (e *evalCtx) peek() val { return e.stack[len(e.stack)-1] }

func evalExpr(ce *compiledExpr, cp *compiledPlan, ec *evalCtx) val {
	code := ce.code
	for pc := 0; pc < len(code); {
		in := code[pc]
		pc++
		switch in.op {
		case opLoadConst:
			ec.push(ce.consts[in.a])
		case opLoadPath:
			ec.push(pathGet(ec.row, ce.paths[in.a]))
		case opLoadRow:
			ec.push(ec.row)
		case opNot:
			v := ec.pop()
			t, known := v.asBool3()
			if !known {
				ec.push(val{typ: TypeNull})
			} else {
				ec.push(val{typ: TypeBool, b: !t})
			}
		case opNeg:
			v := ec.pop()
			if n, ok := v.asNumber(); ok {
				if v.typ == TypeInt && n == float64(int64(n)) {
					ec.push(val{typ: TypeInt, i: -int64(n)})
				} else {
					ec.push(val{typ: TypeFloat, f: -n})
				}
			} else {
				ec.push(val{typ: TypeNull})
			}
		case opAdd, opSub, opMul, opDiv, opMod, opDivInt:
			r := ec.pop()
			l := ec.pop()
			ec.push(arith(in.op, l, r))
		case opEq, opNeq, opLt, opLte, opGt, opGte, opNullSafeEq:
			r := ec.pop()
			l := ec.pop()
			ec.push(compare(in.op, l, r))
		case opBitAnd, opBitOr, opBitXor, opShl, opShr:
			r := ec.pop()
			l := ec.pop()
			ec.push(bitwise(in.op, l, r))
		case opBitNot:
			v := ec.pop()
			ec.push(bitNot(v))
		case opBinary:
			v := ec.pop()
			s, ok := v.toString()
			if !ok {
				ec.push(val{typ: TypeNull})
			} else {
				ec.push(val{typ: TypeString, s: s})
			}
		case opXor:
			r := ec.pop()
			l := ec.pop()
			lt, lk := l.asBool3()
			rt, rk := r.asBool3()
			if !lk || !rk {
				ec.push(val{typ: TypeNull})
			} else {
				ec.push(val{typ: TypeBool, b: lt != rt})
			}
		case opIsNull:
			v := ec.pop()
			ec.push(val{typ: TypeBool, b: v.typ == TypeNull})
		case opIsNotNull:
			v := ec.pop()
			ec.push(val{typ: TypeBool, b: v.typ != TypeNull})
		case opAndJumpF:
			v := ec.peek()
			t, known := v.asBool3()
			if !known || !t {
				pc = in.a
			} else {
				ec.pop()
			}
		case opOrJumpT:
			v := ec.peek()
			t, known := v.asBool3()
			if known && t {
				pc = in.a
			} else {
				ec.pop()
			}
		case opJump:
			pc = in.a
		case opJumpIfNotTrue:
			v := ec.pop()
			t, known := v.asBool3()
			if !known || !t {
				pc = in.a
			}
		case opLike, opNotLike:
			var esc string
			hasEsc := in.a == 1
			if hasEsc {
				ev := ec.pop()
				esc, _ = ev.toString()
				if esc == "" {
					esc = "\\"
				}
			} else {
				esc = "\\"
			}
			pat := ec.pop()
			x := ec.pop()
			ok := matchLike(x, pat, esc)
			if in.op == opNotLike {
				if ok.typ == TypeBool {
					ok.b = !ok.b
				}
			}
			ec.push(ok)
		case opRegexp:
			r := ec.pop()
			l := ec.pop()
			ec.push(matchRegexp(l, r))
		case opIn, opNotIn:
			n := in.a
			vals := make([]val, n)
			for i := n - 1; i >= 0; i-- {
				vals[i] = ec.pop()
			}
			x := ec.pop()
			res := inList(x, vals)
			if in.op == opNotIn {
				if res.typ == TypeBool {
					res.b = !res.b
				}
			}
			ec.push(res)
		case opBetween, opNotBetween:
			high := ec.pop()
			low := ec.pop()
			x := ec.pop()
			res := between(x, low, high)
			if in.op == opNotBetween {
				if res.typ == TypeBool {
					res.b = !res.b
				}
			}
			ec.push(res)
		case opCall:
			argc := in.b
			if cap(ec.args) < argc {
				ec.args = make([]Value, argc)
			} else {
				ec.args = ec.args[:argc]
			}
			for i := argc - 1; i >= 0; i-- {
				ec.args[i] = ec.pop()
			}
			fn := cp.funcs[in.a]
			res, err := fn.fn(callCtx{eng: cp.engine}, ec.args)
			if err != nil || res == nil {
				ec.push(val{typ: TypeNull})
			} else {
				ec.push(asVal(res))
			}
		case opCast:
			v := ec.pop()
			ec.push(doCast(v, cp.castTypes[in.a]))
		default:
			ec.push(val{typ: TypeNull})
			return val{typ: TypeNull}
		}
	}
	if len(ec.stack) == 0 {
		return val{typ: TypeNull}
	}
	return ec.pop()
}

func arith(op opcode, l, r val) val {
	if l.typ == TypeNull || r.typ == TypeNull {
		return val{typ: TypeNull}
	}
	// string concat only for + when either is string? MySQL + is numeric. Use concat() for strings.
	lf, lok := l.asNumber()
	rf, rok := r.asNumber()
	if !lok || !rok {
		return val{typ: TypeNull}
	}
	bothInt := l.typ == TypeInt && r.typ == TypeInt
	switch op {
	case opAdd:
		if bothInt {
			return val{typ: TypeInt, i: l.i + r.i}
		}
		return val{typ: TypeFloat, f: lf + rf}
	case opSub:
		if bothInt {
			return val{typ: TypeInt, i: l.i - r.i}
		}
		return val{typ: TypeFloat, f: lf - rf}
	case opMul:
		if bothInt {
			return val{typ: TypeInt, i: l.i * r.i}
		}
		return val{typ: TypeFloat, f: lf * rf}
	case opDiv:
		if rf == 0 {
			return val{typ: TypeNull}
		}
		return val{typ: TypeFloat, f: lf / rf}
	case opDivInt:
		if rf == 0 {
			return val{typ: TypeNull}
		}
		return val{typ: TypeInt, i: int64(lf) / int64(rf)}
	case opMod:
		if rf == 0 {
			return val{typ: TypeNull}
		}
		if bothInt {
			return val{typ: TypeInt, i: l.i % r.i}
		}
		return val{typ: TypeFloat, f: math.Mod(lf, rf)}
	default:
		return val{typ: TypeNull}
	}
}

func compare(op opcode, l, r val) val {
	if op == opNullSafeEq {
		if l.typ == TypeNull && r.typ == TypeNull {
			return val{typ: TypeBool, b: true}
		}
		if l.typ == TypeNull || r.typ == TypeNull {
			return val{typ: TypeBool, b: false}
		}
		cmp, ok := cmpVal(l, r)
		if !ok {
			return val{typ: TypeBool, b: false}
		}
		return val{typ: TypeBool, b: cmp == 0}
	}
	if l.typ == TypeNull || r.typ == TypeNull {
		return val{typ: TypeNull}
	}
	cmp, ok := cmpVal(l, r)
	if !ok {
		return val{typ: TypeNull}
	}
	var b bool
	switch op {
	case opEq:
		b = cmp == 0
	case opNeq:
		b = cmp != 0
	case opLt:
		b = cmp < 0
	case opLte:
		b = cmp <= 0
	case opGt:
		b = cmp > 0
	case opGte:
		b = cmp >= 0
	}
	return val{typ: TypeBool, b: b}
}

func bitwise(op opcode, l, r val) val {
	li, lok := l.Int()
	ri, rok := r.Int()
	if !lok {
		if n, ok := l.asNumber(); ok {
			li, lok = int64(n), true
		}
	}
	if !rok {
		if n, ok := r.asNumber(); ok {
			ri, rok = int64(n), true
		}
	}
	if !lok || !rok {
		return val{typ: TypeNull}
	}
	switch op {
	case opBitAnd:
		return val{typ: TypeInt, i: li & ri}
	case opBitOr:
		return val{typ: TypeInt, i: li | ri}
	case opBitXor:
		return val{typ: TypeInt, i: li ^ ri}
	case opShl:
		return val{typ: TypeInt, i: li << uint(ri)}
	case opShr:
		return val{typ: TypeInt, i: li >> uint(ri)}
	default:
		return val{typ: TypeNull}
	}
}

func bitNot(v val) val {
	i, ok := v.Int()
	if !ok {
		if n, ok2 := v.asNumber(); ok2 {
			i, ok = int64(n), true
		}
	}
	if !ok {
		return val{typ: TypeNull}
	}
	return val{typ: TypeInt, i: ^i}
}

func inList(x val, list []val) val {
	if x.typ == TypeNull {
		return val{typ: TypeNull}
	}
	seenNull := false
	for _, v := range list {
		if v.typ == TypeNull {
			seenNull = true
			continue
		}
		c := compare(opEq, x, v)
		if c.typ == TypeBool && c.b {
			return val{typ: TypeBool, b: true}
		}
	}
	if seenNull {
		return val{typ: TypeNull}
	}
	return val{typ: TypeBool, b: false}
}

func between(x, low, high val) val {
	a := compare(opGte, x, low)
	b := compare(opLte, x, high)
	if a.typ == TypeNull || b.typ == TypeNull {
		return val{typ: TypeNull}
	}
	return val{typ: TypeBool, b: a.b && b.b}
}

func matchLike(x, pat val, esc string) val {
	xs, xok := x.toString()
	ps, pok := pat.toString()
	if !xok || !pok {
		return val{typ: TypeNull}
	}
	return val{typ: TypeBool, b: likeMatch(xs, ps, esc)}
}

func likeMatch(s, pattern, escape string) bool {
	esc := byte('\\')
	if escape != "" {
		esc = escape[0]
	}
	si, pi := 0, 0
	starS, starP := -1, -1
	for si < len(s) {
		if pi < len(pattern) {
			if pattern[pi] == esc && pi+1 < len(pattern) {
				if s[si] == pattern[pi+1] {
					si++
					pi += 2
					continue
				}
				goto star
			}
			if pattern[pi] == '%' {
				starS, starP = si, pi
				pi++
				continue
			}
			if pattern[pi] == '_' || pattern[pi] == s[si] {
				si++
				pi++
				continue
			}
		}
	star:
		if starP >= 0 {
			starS++
			si = starS
			pi = starP + 1
			continue
		}
		return false
	}
	for pi < len(pattern) && pattern[pi] == '%' {
		pi++
	}
	return pi == len(pattern)
}

func matchRegexp(x, pat val) val {
	xs, xok := x.toString()
	ps, pok := pat.toString()
	if !xok || !pok {
		return val{typ: TypeNull}
	}
	ok, err := regexpMatch(xs, ps)
	if err != nil {
		return val{typ: TypeNull}
	}
	return val{typ: TypeBool, b: ok}
}

func cmpVal(l, r val) (int, bool) {
	if l.typ == TypeString && r.typ == TypeString {
		return strings.Compare(l.s, r.s), true
	}
	if l.typ == TypeBool && r.typ == TypeBool {
		li, ri := 0, 0
		if l.b {
			li = 1
		}
		if r.b {
			ri = 1
		}
		return li - ri, true
	}
	lf, lok := l.asNumber()
	rf, rok := r.asNumber()
	if lok && rok {
		switch {
		case lf < rf:
			return -1, true
		case lf > rf:
			return 1, true
		default:
			return 0, true
		}
	}
	ls, lok := l.toString()
	rs, rok := r.toString()
	if !lok || !rok {
		return 0, false
	}
	return strings.Compare(ls, rs), true
}

func doCast(v val, typ string) val {
	typ = strings.ToLower(strings.TrimSpace(typ))
	if v.typ == TypeNull {
		return v
	}
	switch typ {
	case "signed", "int", "integer", "bigint":
		if n, ok := v.asNumber(); ok {
			return val{typ: TypeInt, i: int64(n)}
		}
		if s, ok := v.toString(); ok {
			i, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
			if err != nil {
				f, err2 := strconv.ParseFloat(strings.TrimSpace(s), 64)
				if err2 != nil {
					return val{typ: TypeNull}
				}
				return val{typ: TypeInt, i: int64(f)}
			}
			return val{typ: TypeInt, i: i}
		}
		return val{typ: TypeNull}
	case "unsigned":
		if n, ok := v.asNumber(); ok {
			if n < 0 {
				n = 0
			}
			return val{typ: TypeInt, i: int64(n)}
		}
		return val{typ: TypeNull}
	case "decimal", "double", "float", "real", "numeric":
		if n, ok := v.asNumber(); ok {
			return val{typ: TypeFloat, f: n}
		}
		return val{typ: TypeNull}
	case "char", "varchar", "text", "binary":
		s, ok := v.toString()
		if !ok {
			return val{typ: TypeNull}
		}
		return val{typ: TypeString, s: s}
	case "json":
		// keep complex as-is; scalars stringify
		if v.typ == TypeObject || v.typ == TypeArray {
			return v
		}
		s, ok := v.toString()
		if !ok {
			return val{typ: TypeNull}
		}
		return val{typ: TypeString, s: s}
	default:
		return val{typ: TypeNull}
	}
}
