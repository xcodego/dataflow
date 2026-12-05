package jsonsql

import (
	"regexp"
	"strings"
)

func registerRegexBuiltins() {
	registerBuiltin("regexp_like", -1, fnRegexpLike)
	registerBuiltin("regexp_replace", -1, fnRegexpReplace)
	registerBuiltin("regexp_substr", -1, fnRegexpSubstr)
	registerBuiltin("regexp_instr", -1, fnRegexpInstr)
}

func regexpMatch(s, pattern string) (bool, error) {
	re, err := regexp.Compile(mysqlRegexpToGo(pattern))
	if err != nil {
		return false, err
	}
	return re.MatchString(s), nil
}

func mysqlRegexpToGo(p string) string {
	// MySQL REGEXP is substring match by default; Go needs unanchored — already is.
	return p
}

func fnRegexpLike(_ CallCtx, args []Value) (Value, error) {
	if len(args) < 2 {
		return Null(), nil
	}
	s, ok1 := argString(args[0])
	p, ok2 := argString(args[1])
	if !ok1 || !ok2 {
		return Null(), nil
	}
	ok, err := regexpMatch(s, p)
	if err != nil {
		return Null(), nil
	}
	return Bool(ok), nil
}

func fnRegexpReplace(_ CallCtx, args []Value) (Value, error) {
	if len(args) < 3 {
		return Null(), nil
	}
	s, ok1 := argString(args[0])
	p, ok2 := argString(args[1])
	rep, ok3 := argString(args[2])
	if !ok1 || !ok2 || !ok3 {
		return Null(), nil
	}
	re, err := regexp.Compile(mysqlRegexpToGo(p))
	if err != nil {
		return Null(), nil
	}
	return String(re.ReplaceAllString(s, rep)), nil
}

func fnRegexpSubstr(_ CallCtx, args []Value) (Value, error) {
	if len(args) < 2 {
		return Null(), nil
	}
	s, ok1 := argString(args[0])
	p, ok2 := argString(args[1])
	if !ok1 || !ok2 {
		return Null(), nil
	}
	re, err := regexp.Compile(mysqlRegexpToGo(p))
	if err != nil {
		return Null(), nil
	}
	m := re.FindString(s)
	if m == "" {
		return Null(), nil
	}
	return String(m), nil
}

func fnRegexpInstr(_ CallCtx, args []Value) (Value, error) {
	if len(args) < 2 {
		return Null(), nil
	}
	s, ok1 := argString(args[0])
	p, ok2 := argString(args[1])
	if !ok1 || !ok2 {
		return Null(), nil
	}
	re, err := regexp.Compile(mysqlRegexpToGo(p))
	if err != nil {
		return Null(), nil
	}
	loc := re.FindStringIndex(s)
	if loc == nil {
		return Int(0), nil
	}
	return Int(int64(len([]rune(s[:loc[0]])) + 1)), nil
}

var _ = strings.Builder{}
