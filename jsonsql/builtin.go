package jsonsql

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"unicode/utf8"
)

type builtin struct {
	fn   UDF
	nArg int // -1 = variadic
}

var builtins = map[string]builtin{}

func registerBuiltin(name string, nArg int, fn UDF) {
	builtins[strings.ToLower(name)] = builtin{fn: fn, nArg: nArg}
}

func init() {
	registerFlowBuiltins()
	registerStringBuiltins()
	registerNumericBuiltins()
	registerJSONBuiltins()
	registerDateTimeBuiltins()
	registerCryptoBuiltins()
	registerRegexBuiltins()
}

func isBuiltinName(name string) bool {
	name = strings.ToLower(name)
	if name == "cast" || name == "convert" {
		return true
	}
	_, ok := builtins[name]
	return ok
}

func argString(v Value) (string, bool) {
	return asVal(v).toString()
}

func argInt(v Value) (int64, bool) {
	x := asVal(v)
	if i, ok := x.Int(); ok {
		return i, true
	}
	if n, ok := x.asNumber(); ok {
		return int64(n), true
	}
	return 0, false
}

func argFloat(v Value) (float64, bool) {
	return asVal(v).asNumber()
}

func registerFlowBuiltins() {
	registerBuiltin("ifnull", 2, fnIfNull)
	registerBuiltin("coalesce", -1, fnCoalesce)
	registerBuiltin("if", 3, fnIf)
	registerBuiltin("nullif", 2, fnNullIf)
	registerBuiltin("isnull", 1, fnIsNull)
	registerBuiltin("greatest", -1, fnGreatest)
	registerBuiltin("least", -1, fnLeast)
}

func fnIfNull(_ CallCtx, args []Value) (Value, error) {
	if len(args) != 2 {
		return Null(), nil
	}
	if !args[0].IsNull() {
		return args[0], nil
	}
	return args[1], nil
}

func fnCoalesce(_ CallCtx, args []Value) (Value, error) {
	for _, a := range args {
		if a != nil && !a.IsNull() {
			return a, nil
		}
	}
	return Null(), nil
}

func fnIf(_ CallCtx, args []Value) (Value, error) {
	if len(args) != 3 {
		return Null(), nil
	}
	t, known := asVal(args[0]).asBool3()
	if known && t {
		return args[1], nil
	}
	return args[2], nil
}

func fnNullIf(_ CallCtx, args []Value) (Value, error) {
	if len(args) != 2 {
		return Null(), nil
	}
	c := compare(opEq, asVal(args[0]), asVal(args[1]))
	if c.typ == TypeBool && c.b {
		return Null(), nil
	}
	return args[0], nil
}

func fnIsNull(_ CallCtx, args []Value) (Value, error) {
	if len(args) != 1 {
		return Null(), nil
	}
	return Bool(args[0].IsNull()), nil
}

func fnGreatest(_ CallCtx, args []Value) (Value, error) {
	if len(args) == 0 {
		return Null(), nil
	}
	best := asVal(args[0])
	for i := 1; i < len(args); i++ {
		v := asVal(args[i])
		if v.typ == TypeNull || best.typ == TypeNull {
			return Null(), nil
		}
		c := compare(opGt, v, best)
		if c.typ == TypeBool && c.b {
			best = v
		}
	}
	return best, nil
}

func fnLeast(_ CallCtx, args []Value) (Value, error) {
	if len(args) == 0 {
		return Null(), nil
	}
	best := asVal(args[0])
	for i := 1; i < len(args); i++ {
		v := asVal(args[i])
		if v.typ == TypeNull || best.typ == TypeNull {
			return Null(), nil
		}
		c := compare(opLt, v, best)
		if c.typ == TypeBool && c.b {
			best = v
		}
	}
	return best, nil
}

func registerStringBuiltins() {
	registerBuiltin("concat", -1, fnConcat)
	registerBuiltin("concat_ws", -1, fnConcatWS)
	registerBuiltin("sprintf", -1, fnSprintf)
	registerBuiltin("upper", 1, fnUpper)
	registerBuiltin("ucase", 1, fnUpper)
	registerBuiltin("lower", 1, fnLower)
	registerBuiltin("lcase", 1, fnLower)
	registerBuiltin("length", 1, fnLengthBytes)
	registerBuiltin("octet_length", 1, fnLengthBytes)
	registerBuiltin("char_length", 1, fnCharLength)
	registerBuiltin("character_length", 1, fnCharLength)
	registerBuiltin("trim", -1, fnTrimVar)
	registerBuiltin("ltrim", 1, fnLTrim)
	registerBuiltin("rtrim", 1, fnRTrim)
	registerBuiltin("replace", 3, fnReplace)
	registerBuiltin("left", 2, fnLeft)
	registerBuiltin("right", 2, fnRight)
	registerBuiltin("substring", -1, fnSubstring)
	registerBuiltin("substr", -1, fnSubstring)
	registerBuiltin("mid", -1, fnSubstring)
	registerBuiltin("insert", 4, fnInsert)
	registerBuiltin("repeat", 2, fnRepeat)
	registerBuiltin("reverse", 1, fnReverse)
	registerBuiltin("instr", 2, fnInstr)
	registerBuiltin("locate", -1, fnLocate)
	registerBuiltin("position", 2, fnPosition) // POSITION(substr IN str) parsed as function with 2 args via locate style — we use locate(substr,str)
	registerBuiltin("find_in_set", 2, fnFindInSet)
	registerBuiltin("field", -1, fnField)
	registerBuiltin("lpad", 3, fnLPad)
	registerBuiltin("rpad", 3, fnRPad)
	registerBuiltin("space", 1, fnSpace)
	registerBuiltin("elt", -1, fnElt)
	registerBuiltin("make_set", -1, fnMakeSet)
	registerBuiltin("substring_index", 3, fnSubstringIndex)
	registerBuiltin("format", -1, fnFormat)
	registerBuiltin("quote", 1, fnQuote)
	registerBuiltin("ascii", 1, fnASCII)
	registerBuiltin("ord", 1, fnOrd)
	registerBuiltin("char", -1, fnChar)
	registerBuiltin("hex", 1, fnHex)
	registerBuiltin("unhex", 1, fnUnhex)
	registerBuiltin("bin", 1, fnBin)
	registerBuiltin("oct", 1, fnOct)
	registerBuiltin("soundex", 1, fnSoundex)
}

func fnConcat(_ CallCtx, args []Value) (Value, error) {
	var b strings.Builder
	for _, a := range args {
		v := asVal(a)
		if v.typ == TypeNull {
			return Null(), nil
		}
		s, ok := v.toString()
		if !ok {
			return Null(), nil
		}
		b.WriteString(s)
	}
	return String(b.String()), nil
}

// fnSprintf is Go fmt.Sprintf: sprintf('%v-%v', a, b). Prefer %v (type-agnostic).
// Also supports %s/%d/%f/... with the same rules as fmt; mismatch yields fmt's %! verb text (not NULL).
func fnSprintf(_ CallCtx, args []Value) (Value, error) {
	if len(args) < 1 {
		return Null(), nil
	}
	format, ok := argString(args[0])
	if !ok {
		return Null(), nil
	}
	vals := make([]any, 0, len(args)-1)
	for _, a := range args[1:] {
		vals = append(vals, valueToGoAny(asVal(a)))
	}
	return String(fmt.Sprintf(format, vals...)), nil
}

func valueToGoAny(v val) any {
	switch v.typ {
	case TypeNull:
		return nil
	case TypeBool:
		return v.b
	case TypeInt:
		return v.i
	case TypeFloat:
		return v.f
	case TypeString:
		return v.s
	case TypeArray, TypeObject:
		buf := bufPool.Get().(*bytes.Buffer)
		buf.Reset()
		defer bufPool.Put(buf)
		if err := encodeVal(v, buf); err != nil {
			return nil
		}
		return buf.String()
	default:
		return nil
	}
}

func fnConcatWS(_ CallCtx, args []Value) (Value, error) {
	if len(args) < 1 {
		return Null(), nil
	}
	sep, ok := argString(args[0])
	if !ok {
		return Null(), nil
	}
	var parts []string
	for _, a := range args[1:] {
		v := asVal(a)
		if v.typ == TypeNull {
			continue
		}
		s, ok := v.toString()
		if !ok {
			continue
		}
		parts = append(parts, s)
	}
	return String(strings.Join(parts, sep)), nil
}

func fnUpper(_ CallCtx, args []Value) (Value, error) {
	s, ok := argString(args[0])
	if !ok {
		return Null(), nil
	}
	return String(strings.ToUpper(s)), nil
}

func fnLower(_ CallCtx, args []Value) (Value, error) {
	s, ok := argString(args[0])
	if !ok {
		return Null(), nil
	}
	return String(strings.ToLower(s)), nil
}

func fnLengthBytes(_ CallCtx, args []Value) (Value, error) {
	s, ok := argString(args[0])
	if !ok {
		return Null(), nil
	}
	return Int(int64(len(s))), nil
}

func fnCharLength(_ CallCtx, args []Value) (Value, error) {
	s, ok := argString(args[0])
	if !ok {
		return Null(), nil
	}
	return Int(int64(utf8.RuneCountInString(s))), nil
}

func fnTrimVar(_ CallCtx, args []Value) (Value, error) {
	if len(args) == 1 {
		s, ok := argString(args[0])
		if !ok {
			return Null(), nil
		}
		return String(strings.TrimSpace(s)), nil
	}
	// trim(remstr, str) simplified
	if len(args) == 2 {
		cut, ok1 := argString(args[0])
		s, ok2 := argString(args[1])
		if !ok1 || !ok2 {
			return Null(), nil
		}
		return String(strings.Trim(s, cut)), nil
	}
	return Null(), nil
}

func fnLTrim(_ CallCtx, args []Value) (Value, error) {
	s, ok := argString(args[0])
	if !ok {
		return Null(), nil
	}
	return String(strings.TrimLeft(s, " \t\r\n")), nil
}

func fnRTrim(_ CallCtx, args []Value) (Value, error) {
	s, ok := argString(args[0])
	if !ok {
		return Null(), nil
	}
	return String(strings.TrimRight(s, " \t\r\n")), nil
}

func fnReplace(_ CallCtx, args []Value) (Value, error) {
	s, ok1 := argString(args[0])
	old, ok2 := argString(args[1])
	neu, ok3 := argString(args[2])
	if !ok1 || !ok2 || !ok3 {
		return Null(), nil
	}
	return String(strings.ReplaceAll(s, old, neu)), nil
}

func fnLeft(_ CallCtx, args []Value) (Value, error) {
	s, ok := argString(args[0])
	n, ok2 := argInt(args[1])
	if !ok || !ok2 {
		return Null(), nil
	}
	runes := []rune(s)
	if n < 0 {
		n = 0
	}
	if int(n) > len(runes) {
		n = int64(len(runes))
	}
	return String(string(runes[:n])), nil
}

func fnRight(_ CallCtx, args []Value) (Value, error) {
	s, ok := argString(args[0])
	n, ok2 := argInt(args[1])
	if !ok || !ok2 {
		return Null(), nil
	}
	runes := []rune(s)
	if n < 0 {
		n = 0
	}
	if int(n) > len(runes) {
		n = int64(len(runes))
	}
	return String(string(runes[len(runes)-int(n):])), nil
}

func fnSubstring(_ CallCtx, args []Value) (Value, error) {
	if len(args) < 2 {
		return Null(), nil
	}
	s, ok := argString(args[0])
	pos, ok2 := argInt(args[1])
	if !ok || !ok2 {
		return Null(), nil
	}
	runes := []rune(s)
	var length int64 = int64(len(runes))
	if len(args) >= 3 {
		length, ok2 = argInt(args[2])
		if !ok2 {
			return Null(), nil
		}
	}
	// MySQL: pos 1-based; negative from end
	var start int
	if pos > 0 {
		start = int(pos - 1)
	} else if pos < 0 {
		start = len(runes) + int(pos)
	} else {
		return String(""), nil
	}
	if start < 0 {
		start = 0
	}
	if start >= len(runes) {
		return String(""), nil
	}
	end := start + int(length)
	if length < 0 {
		return String(""), nil
	}
	if end > len(runes) {
		end = len(runes)
	}
	return String(string(runes[start:end])), nil
}

func fnInsert(_ CallCtx, args []Value) (Value, error) {
	s, ok1 := argString(args[0])
	pos, ok2 := argInt(args[1])
	length, ok3 := argInt(args[2])
	newstr, ok4 := argString(args[3])
	if !ok1 || !ok2 || !ok3 || !ok4 {
		return Null(), nil
	}
	runes := []rune(s)
	if pos < 1 || int(pos) > len(runes)+1 {
		return String(s), nil
	}
	start := int(pos - 1)
	end := start + int(length)
	if end > len(runes) {
		end = len(runes)
	}
	if end < start {
		end = start
	}
	return String(string(runes[:start]) + newstr + string(runes[end:])), nil
}

func fnRepeat(_ CallCtx, args []Value) (Value, error) {
	s, ok := argString(args[0])
	n, ok2 := argInt(args[1])
	if !ok || !ok2 || n < 0 {
		return Null(), nil
	}
	if n == 0 {
		return String(""), nil
	}
	return String(strings.Repeat(s, int(n))), nil
}

func fnReverse(_ CallCtx, args []Value) (Value, error) {
	s, ok := argString(args[0])
	if !ok {
		return Null(), nil
	}
	r := []rune(s)
	for i, j := 0, len(r)-1; i < j; i, j = i+1, j-1 {
		r[i], r[j] = r[j], r[i]
	}
	return String(string(r)), nil
}

func fnInstr(_ CallCtx, args []Value) (Value, error) {
	s, ok1 := argString(args[0])
	sub, ok2 := argString(args[1])
	if !ok1 || !ok2 {
		return Null(), nil
	}
	i := strings.Index(s, sub)
	if i < 0 {
		return Int(0), nil
	}
	return Int(int64(utf8.RuneCountInString(s[:i]) + 1)), nil
}

func fnLocate(_ CallCtx, args []Value) (Value, error) {
	if len(args) < 2 {
		return Null(), nil
	}
	sub, ok1 := argString(args[0])
	s, ok2 := argString(args[1])
	if !ok1 || !ok2 {
		return Null(), nil
	}
	start := 0
	if len(args) >= 3 {
		pos, ok := argInt(args[2])
		if !ok || pos < 1 {
			return Int(0), nil
		}
		runes := []rune(s)
		if int(pos) > len(runes) {
			return Int(0), nil
		}
		start = len(string(runes[:pos-1]))
	}
	i := strings.Index(s[start:], sub)
	if i < 0 {
		return Int(0), nil
	}
	return Int(int64(utf8.RuneCountInString(s[:start+i]) + 1)), nil
}

func fnPosition(_ CallCtx, args []Value) (Value, error) {
	// treat as locate(substr, str)
	return fnLocate(nil, args)
}

func fnFindInSet(_ CallCtx, args []Value) (Value, error) {
	str, ok1 := argString(args[0])
	strlist, ok2 := argString(args[1])
	if !ok1 || !ok2 {
		return Null(), nil
	}
	if strlist == "" {
		return Int(0), nil
	}
	parts := strings.Split(strlist, ",")
	for i, p := range parts {
		if p == str {
			return Int(int64(i + 1)), nil
		}
	}
	return Int(0), nil
}

func fnField(_ CallCtx, args []Value) (Value, error) {
	if len(args) < 1 {
		return Null(), nil
	}
	target := asVal(args[0])
	for i := 1; i < len(args); i++ {
		c := compare(opEq, target, asVal(args[i]))
		if c.typ == TypeBool && c.b {
			return Int(int64(i)), nil
		}
	}
	return Int(0), nil
}

func fnLPad(_ CallCtx, args []Value) (Value, error) {
	s, ok1 := argString(args[0])
	n, ok2 := argInt(args[1])
	pad, ok3 := argString(args[2])
	if !ok1 || !ok2 || !ok3 || pad == "" {
		return Null(), nil
	}
	runes := []rune(s)
	if int(n) <= len(runes) {
		return String(string(runes[:n])), nil
	}
	need := int(n) - len(runes)
	pr := []rune(pad)
	var b strings.Builder
	for need > 0 {
		for _, r := range pr {
			if need == 0 {
				break
			}
			b.WriteRune(r)
			need--
		}
	}
	b.WriteString(s)
	return String(b.String()), nil
}

func fnRPad(_ CallCtx, args []Value) (Value, error) {
	s, ok1 := argString(args[0])
	n, ok2 := argInt(args[1])
	pad, ok3 := argString(args[2])
	if !ok1 || !ok2 || !ok3 || pad == "" {
		return Null(), nil
	}
	runes := []rune(s)
	if int(n) <= len(runes) {
		return String(string(runes[:n])), nil
	}
	need := int(n) - len(runes)
	pr := []rune(pad)
	var b strings.Builder
	b.WriteString(s)
	for need > 0 {
		for _, r := range pr {
			if need == 0 {
				break
			}
			b.WriteRune(r)
			need--
		}
	}
	return String(b.String()), nil
}

func fnSpace(_ CallCtx, args []Value) (Value, error) {
	n, ok := argInt(args[0])
	if !ok || n < 0 {
		return Null(), nil
	}
	return String(strings.Repeat(" ", int(n))), nil
}

func fnElt(_ CallCtx, args []Value) (Value, error) {
	if len(args) < 2 {
		return Null(), nil
	}
	n, ok := argInt(args[0])
	if !ok || n < 1 || int(n) >= len(args) {
		return Null(), nil
	}
	return args[n], nil
}

func fnMakeSet(_ CallCtx, args []Value) (Value, error) {
	if len(args) < 1 {
		return Null(), nil
	}
	bits, ok := argInt(args[0])
	if !ok {
		return Null(), nil
	}
	var parts []string
	for i := 1; i < len(args); i++ {
		if bits&(1<<uint(i-1)) != 0 {
			if s, ok := argString(args[i]); ok {
				parts = append(parts, s)
			}
		}
	}
	return String(strings.Join(parts, ",")), nil
}

func fnSubstringIndex(_ CallCtx, args []Value) (Value, error) {
	s, ok1 := argString(args[0])
	delim, ok2 := argString(args[1])
	count, ok3 := argInt(args[2])
	if !ok1 || !ok2 || !ok3 || delim == "" {
		return Null(), nil
	}
	if count == 0 {
		return String(""), nil
	}
	parts := strings.Split(s, delim)
	if count > 0 {
		if int(count) >= len(parts) {
			return String(s), nil
		}
		return String(strings.Join(parts[:count], delim)), nil
	}
	count = -count
	if int(count) >= len(parts) {
		return String(s), nil
	}
	return String(strings.Join(parts[len(parts)-int(count):], delim)), nil
}

func fnFormat(_ CallCtx, args []Value) (Value, error) {
	if len(args) < 2 {
		return Null(), nil
	}
	f, ok1 := argFloat(args[0])
	d, ok2 := argInt(args[1])
	if !ok1 || !ok2 {
		return Null(), nil
	}
	return String(formatNumber(f, int(d))), nil
}

func formatNumber(f float64, decimals int) string {
	if decimals < 0 {
		decimals = 0
	}
	s := formatFloatDec(f, decimals)
	parts := strings.SplitN(s, ".", 2)
	intp := parts[0]
	neg := false
	if strings.HasPrefix(intp, "-") {
		neg = true
		intp = intp[1:]
	}
	var b strings.Builder
	for i, c := range intp {
		if i > 0 && (len(intp)-i)%3 == 0 {
			b.WriteByte(',')
		}
		b.WriteRune(c)
	}
	out := b.String()
	if neg {
		out = "-" + out
	}
	if len(parts) == 2 {
		out += "." + parts[1]
	}
	return out
}

func fnQuote(_ CallCtx, args []Value) (Value, error) {
	s, ok := argString(args[0])
	if !ok {
		return Null(), nil
	}
	b, _ := json.Marshal(s)
	// MySQL QUOTE uses single quotes; approximate
	inner := string(b)
	if len(inner) >= 2 && inner[0] == '"' {
		inner = "'" + strings.ReplaceAll(inner[1:len(inner)-1], `'`, `\'`) + "'"
	}
	return String(inner), nil
}

func fnASCII(_ CallCtx, args []Value) (Value, error) {
	s, ok := argString(args[0])
	if !ok || s == "" {
		return Int(0), nil
	}
	return Int(int64(s[0])), nil
}

func fnOrd(_ CallCtx, args []Value) (Value, error) {
	s, ok := argString(args[0])
	if !ok || s == "" {
		return Int(0), nil
	}
	r, _ := utf8.DecodeRuneInString(s)
	return Int(int64(r)), nil
}

func fnChar(_ CallCtx, args []Value) (Value, error) {
	var b strings.Builder
	for _, a := range args {
		n, ok := argInt(a)
		if !ok {
			continue
		}
		b.WriteRune(rune(n))
	}
	return String(b.String()), nil
}

func fnHex(_ CallCtx, args []Value) (Value, error) {
	v := asVal(args[0])
	if v.typ == TypeInt || v.typ == TypeFloat {
		n, _ := v.asNumber()
		return String(strings.ToUpper(formatHexInt(int64(n)))), nil
	}
	s, ok := v.toString()
	if !ok {
		return Null(), nil
	}
	return String(strings.ToUpper(formatHexBytes([]byte(s)))), nil
}

func fnUnhex(_ CallCtx, args []Value) (Value, error) {
	s, ok := argString(args[0])
	if !ok {
		return Null(), nil
	}
	b, err := parseHex(s)
	if err != nil {
		return Null(), nil
	}
	return String(string(b)), nil
}

func fnBin(_ CallCtx, args []Value) (Value, error) {
	n, ok := argInt(args[0])
	if !ok {
		return Null(), nil
	}
	return String(formatBin(n)), nil
}

func fnOct(_ CallCtx, args []Value) (Value, error) {
	n, ok := argInt(args[0])
	if !ok {
		return Null(), nil
	}
	return String(formatOct(n)), nil
}

func fnSoundex(_ CallCtx, args []Value) (Value, error) {
	s, ok := argString(args[0])
	if !ok {
		return Null(), nil
	}
	return String(soundex(s)), nil
}

// WeakSchema is an optional type hint map field -> type name (M2).
type WeakSchema map[string]string
