package jsonsql

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
)

type opcode byte

const (
	opLoadConst opcode = iota
	opLoadPath
	opLoadRow
	opNot
	opNeg
	opAdd
	opSub
	opMul
	opDiv
	opMod
	opEq
	opNeq
	opNullSafeEq
	opLt
	opLte
	opGt
	opGte
	opIsNull
	opIsNotNull
	opAndJumpF // AND short-circuit
	opOrJumpT  // OR short-circuit
	opXor
	opJump
	opJumpIfNotTrue // CASE: pop; if not true jump
	opCall
	opCast
	opBitAnd
	opBitOr
	opBitXor
	opBitNot
	opShl
	opShr
	opDivInt
	opLike
	opNotLike
	opRegexp
	opIn // a = argc of list values below x on stack: x, v1..vn
	opNotIn
	opBetween // stack: x, low, high
	opNotBetween
	opBinary
)

type instr struct {
	op opcode
	a  int
	b  int
}

type compiledExpr struct {
	code   []instr
	consts []val
	paths  [][]pathSeg
}

type compiledPlan struct {
	sql       string
	hash      string
	engine    *engine
	star      bool
	aliases   []string
	proj      []compiledExpr
	where     *compiledExpr
	funcs     []fnRef
	castTypes []string
	keepKeys  map[string]struct{} // top-level keys for on-demand prune; nil if SELECT *
}

type fnRef struct {
	name string
	fn   UDF
	nArg int
}

func compileStmt(st *selectStmt, eng *engine, sql string) (*compiledPlan, error) {
	cp := &compiledPlan{
		sql:    sql,
		hash:   hashSQL(sql),
		engine: eng,
		star:   st.star,
	}
	if st.star && len(st.items) == 1 && st.items[0].star {
		cp.aliases = []string{"*"}
		cp.proj = []compiledExpr{{}}
	} else {
		exprIdx := 0
		for _, it := range st.items {
			if it.star {
				cp.star = true
				cp.aliases = append(cp.aliases, "*")
				cp.proj = append(cp.proj, compiledExpr{})
				continue
			}
			ce, err := compileExpr(it.expr, cp)
			if err != nil {
				return nil, err
			}
			alias := it.alias
			if alias == "" {
				alias = defaultAlias(it.expr, exprIdx)
				exprIdx++
			}
			cp.aliases = append(cp.aliases, alias)
			cp.proj = append(cp.proj, ce)
		}
	}
	if st.hasWhere {
		ce, err := compileExpr(st.where, cp)
		if err != nil {
			return nil, err
		}
		cp.where = &ce
	}
	optimizePlan(cp)
	if !cp.star {
		cp.keepKeys = topLevelKeysFromPaths(cp.referencedPaths())
	}
	return cp, nil
}

func hashSQL(sql string) string {
	sum := sha256.Sum256([]byte(sql))
	return hex.EncodeToString(sum[:8])
}

func defaultAlias(e expr, idx int) string {
	if p, ok := e.(pathExpr); ok && len(p.segs) > 0 {
		last := p.segs[len(p.segs)-1]
		if last.kind == pathKey {
			return last.key
		}
	}
	return fmt.Sprintf("expr_%d", idx+1)
}

func compileExpr(e expr, cp *compiledPlan) (compiledExpr, error) {
	var out compiledExpr
	if err := emitExpr(e, cp, &out); err != nil {
		return out, err
	}
	return out, nil
}

func emitExpr(e expr, cp *compiledPlan, out *compiledExpr) error {
	switch x := e.(type) {
	case litExpr:
		i := len(out.consts)
		out.consts = append(out.consts, x.v)
		out.code = append(out.code, instr{op: opLoadConst, a: i})
	case pathExpr:
		i := len(out.paths)
		out.paths = append(out.paths, x.segs)
		out.code = append(out.code, instr{op: opLoadPath, a: i})
	case unaryExpr:
		if err := emitExpr(x.x, cp, out); err != nil {
			return err
		}
		switch x.op {
		case "NOT":
			out.code = append(out.code, instr{op: opNot})
		case "-":
			out.code = append(out.code, instr{op: opNeg})
		case "~":
			out.code = append(out.code, instr{op: opBitNot})
		case "BINARY":
			out.code = append(out.code, instr{op: opBinary})
		default:
			return fmt.Errorf("unknown unary op %q", x.op)
		}
	case binaryExpr:
		switch x.op {
		case "AND":
			if err := emitExpr(x.left, cp, out); err != nil {
				return err
			}
			jmp := len(out.code)
			out.code = append(out.code, instr{op: opAndJumpF})
			if err := emitExpr(x.right, cp, out); err != nil {
				return err
			}
			out.code[jmp].a = len(out.code)
		case "OR":
			if err := emitExpr(x.left, cp, out); err != nil {
				return err
			}
			jmp := len(out.code)
			out.code = append(out.code, instr{op: opOrJumpT})
			if err := emitExpr(x.right, cp, out); err != nil {
				return err
			}
			out.code[jmp].a = len(out.code)
		case "XOR":
			if err := emitExpr(x.left, cp, out); err != nil {
				return err
			}
			if err := emitExpr(x.right, cp, out); err != nil {
				return err
			}
			out.code = append(out.code, instr{op: opXor})
		default:
			if err := emitExpr(x.left, cp, out); err != nil {
				return err
			}
			if err := emitExpr(x.right, cp, out); err != nil {
				return err
			}
			op, err := binOp(x.op)
			if err != nil {
				return err
			}
			out.code = append(out.code, instr{op: op})
		}
	case inExpr:
		if err := emitExpr(x.x, cp, out); err != nil {
			return err
		}
		for _, it := range x.list {
			if err := emitExpr(it, cp, out); err != nil {
				return err
			}
		}
		op := opIn
		if x.not {
			op = opNotIn
		}
		out.code = append(out.code, instr{op: op, a: len(x.list)})
	case betweenExpr:
		if err := emitExpr(x.x, cp, out); err != nil {
			return err
		}
		if err := emitExpr(x.low, cp, out); err != nil {
			return err
		}
		if err := emitExpr(x.high, cp, out); err != nil {
			return err
		}
		op := opBetween
		if x.not {
			op = opNotBetween
		}
		out.code = append(out.code, instr{op: op})
	case likeExpr:
		if err := emitExpr(x.x, cp, out); err != nil {
			return err
		}
		if err := emitExpr(x.pattern, cp, out); err != nil {
			return err
		}
		if x.escape != nil {
			if err := emitExpr(x.escape, cp, out); err != nil {
				return err
			}
			op := opLike
			if x.not {
				op = opNotLike
			}
			out.code = append(out.code, instr{op: op, a: 1})
		} else {
			op := opLike
			if x.not {
				op = opNotLike
			}
			out.code = append(out.code, instr{op: op, a: 0})
		}
	case memberOfExpr:
		// rewrite to json_contains(array, x) style via builtin member_of
		if err := emitExpr(x.x, cp, out); err != nil {
			return err
		}
		if err := emitExpr(x.array, cp, out); err != nil {
			return err
		}
		fi, _, err := resolveFunc(cp, "member_of", 2)
		if err != nil {
			return err
		}
		out.code = append(out.code, instr{op: opCall, a: fi, b: 2})
	case isNullExpr:
		if err := emitExpr(x.x, cp, out); err != nil {
			return err
		}
		if x.not {
			out.code = append(out.code, instr{op: opIsNotNull})
		} else {
			out.code = append(out.code, instr{op: opIsNull})
		}
	case funcExpr:
		if x.name == "cast" {
			if len(x.args) != 1 {
				return fmt.Errorf("cast expects 1 expression argument")
			}
			if err := emitExpr(x.args[0], cp, out); err != nil {
				return err
			}
			ti := len(cp.castTypes)
			cp.castTypes = append(cp.castTypes, x.castType)
			out.code = append(out.code, instr{op: opCast, a: ti})
			return nil
		}
		for _, a := range x.args {
			if err := emitExpr(a, cp, out); err != nil {
				return err
			}
		}
		fi, _, err := resolveFunc(cp, x.name, len(x.args))
		if err != nil {
			return err
		}
		out.code = append(out.code, instr{op: opCall, a: fi, b: len(x.args)})
	case caseExpr:
		return emitCase(x, cp, out)
	default:
		return fmt.Errorf("unsupported expression type %T", e)
	}
	return nil
}

func emitCase(x caseExpr, cp *compiledPlan, out *compiledExpr) error {
	var endFixes []int
	for _, w := range x.whens {
		if x.operand != nil {
			// simple CASE: operand = when.cond
			if err := emitExpr(x.operand, cp, out); err != nil {
				return err
			}
			if err := emitExpr(w.cond, cp, out); err != nil {
				return err
			}
			out.code = append(out.code, instr{op: opEq})
		} else if err := emitExpr(w.cond, cp, out); err != nil {
			return err
		}
		skip := len(out.code)
		out.code = append(out.code, instr{op: opJumpIfNotTrue})
		if err := emitExpr(w.then, cp, out); err != nil {
			return err
		}
		endFixes = append(endFixes, len(out.code))
		out.code = append(out.code, instr{op: opJump})
		out.code[skip].a = len(out.code)
	}
	if x.else_ != nil {
		if err := emitExpr(x.else_, cp, out); err != nil {
			return err
		}
	} else {
		i := len(out.consts)
		out.consts = append(out.consts, val{typ: TypeNull})
		out.code = append(out.code, instr{op: opLoadConst, a: i})
	}
	end := len(out.code)
	for _, at := range endFixes {
		out.code[at].a = end
	}
	return nil
}

func binOp(op string) (opcode, error) {
	switch op {
	case "+":
		return opAdd, nil
	case "-":
		return opSub, nil
	case "*":
		return opMul, nil
	case "/":
		return opDiv, nil
	case "%":
		return opMod, nil
	case "DIV":
		return opDivInt, nil
	case "=":
		return opEq, nil
	case "<>":
		return opNeq, nil
	case "<=>":
		return opNullSafeEq, nil
	case "<":
		return opLt, nil
	case "<=":
		return opLte, nil
	case ">":
		return opGt, nil
	case ">=":
		return opGte, nil
	case "&":
		return opBitAnd, nil
	case "|":
		return opBitOr, nil
	case "^":
		return opBitXor, nil
	case "<<":
		return opShl, nil
	case ">>":
		return opShr, nil
	case "REGEXP":
		return opRegexp, nil
	default:
		return 0, fmt.Errorf("unknown operator %q", op)
	}
}

func resolveFunc(cp *compiledPlan, name string, argc int) (idx int, nArg int, err error) {
	name = strings.ToLower(name)
	if fn, ok := builtins[name]; ok {
		if fn.nArg >= 0 && fn.nArg != argc {
			return 0, 0, fmt.Errorf("function %s expects %d args, got %d", name, fn.nArg, argc)
		}
		idx = len(cp.funcs)
		cp.funcs = append(cp.funcs, fnRef{name: name, fn: fn.fn, nArg: fn.nArg})
		return idx, fn.nArg, nil
	}
	if cp.engine != nil {
		if u, ok := cp.engine.udfs[name]; ok {
			idx = len(cp.funcs)
			cp.funcs = append(cp.funcs, fnRef{name: name, fn: u.fn, nArg: -1})
			return idx, -1, nil
		}
	}
	return 0, 0, fmt.Errorf("unknown function %s", name)
}

func optimizePlan(cp *compiledPlan) {
	if cp.where != nil {
		*cp.where = cseExpr(*cp.where)
	}
	for i := range cp.proj {
		if i < len(cp.aliases) && cp.aliases[i] == "*" {
			continue
		}
		cp.proj[i] = cseExpr(cp.proj[i])
	}
}

func cseExpr(ce compiledExpr) compiledExpr {
	seen := map[string]int{}
	var newPaths [][]pathSeg
	remap := map[int]int{}
	for i, p := range ce.paths {
		k := pathKeyStr(p)
		if j, ok := seen[k]; ok {
			remap[i] = j
			continue
		}
		j := len(newPaths)
		seen[k] = j
		remap[i] = j
		newPaths = append(newPaths, p)
	}
	ce.paths = newPaths
	for i := range ce.code {
		if ce.code[i].op == opLoadPath {
			ce.code[i].a = remap[ce.code[i].a]
		}
	}
	return ce
}

func pathKeyStr(segs []pathSeg) string {
	var b strings.Builder
	for _, s := range segs {
		if s.kind == pathKey {
			b.WriteByte('.')
			b.WriteString(s.key)
		} else {
			fmt.Fprintf(&b, "[%d]", s.idx)
		}
	}
	return b.String()
}
