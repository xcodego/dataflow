package server

import (
	"encoding/json"
	"io"
	"slices"
	"strconv"
	"strings"
)

// JSON 函数的参数与结果都是 JSON 文本。结果带 j 标记，比较时按 JSON 标量处理
// （JSON 字符串 "x" 与 'x' 相等，JSON 数字与数字按数值比较），与 MySQL 一致。
// 路径支持 $、.key、."key"、[n]、.*、[*]，不支持 ** 与 last。

func jsonVal(s string) sqlVal { return sqlVal{k: kStr, s: s, j: true} }

// parseJSON 解析 JSON 文本，数字保持为 json.Number。有多余内容时失败。
func parseJSON(s string) (any, bool) {
	dec := json.NewDecoder(strings.NewReader(s))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, false
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, false
	}
	return v, true
}

// jsonQuote 返回 JSON 字符串字面量。
func jsonQuote(s string) string {
	b := getBytesBuffer()
	defer putBytesBuffer(b)
	enc := json.NewEncoder(b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(s); err != nil {
		return `""`
	}
	return strings.TrimSuffix(b.String(), "\n")
}

// jsonKeys 返回对象的键，顺序与 MySQL 一致：先按长度，再按字节。
func jsonKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.SortFunc(keys, func(a, b string) int {
		if len(a) != len(b) {
			return len(a) - len(b)
		}
		return strings.Compare(a, b)
	})
	return keys
}

// jsonText 按 MySQL 的格式输出 JSON：键值之间 ": "，元素之间 ", "。
func jsonText(v any) string {
	var b strings.Builder
	writeJSON(&b, v)
	return b.String()
}

func writeJSON(b *strings.Builder, v any) {
	switch x := v.(type) {
	case nil:
		b.WriteString("null")
	case bool:
		b.WriteString(strconv.FormatBool(x))
	case json.Number:
		b.WriteString(x.String())
	case string:
		b.WriteString(jsonQuote(x))
	case []any:
		b.WriteByte('[')
		for i, e := range x {
			if i > 0 {
				b.WriteString(", ")
			}
			writeJSON(b, e)
		}
		b.WriteByte(']')
	case map[string]any:
		b.WriteByte('{')
		for i, k := range jsonKeys(x) {
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString(jsonQuote(k))
			b.WriteString(": ")
			writeJSON(b, x[k])
		}
		b.WriteByte('}')
	}
}

// jsonStep 是路径中的一步：k 键、i 下标、K 所有键（.*）、I 所有元素（[*]）。
type jsonStep struct {
	kind byte
	key  string
	idx  int
}

// parseJSONPath 解析路径，wild 表示含通配符（结果可能有多个）。
func parseJSONPath(s string) (steps []jsonStep, wild, ok bool) {
	s = strings.TrimSpace(s)
	if !strings.HasPrefix(s, "$") {
		return nil, false, false
	}
	for i := 1; i < len(s); {
		switch s[i] {
		case '.':
			i++
			switch {
			case i < len(s) && s[i] == '*':
				steps = append(steps, jsonStep{kind: 'K'})
				wild = true
				i++
			case i < len(s) && s[i] == '"':
				j := i + 1
				for j < len(s) && s[j] != '"' {
					if s[j] == '\\' {
						j++
					}
					j++
				}
				var key string
				if j >= len(s) || json.Unmarshal([]byte(s[i:j+1]), &key) != nil {
					return nil, false, false
				}
				steps = append(steps, jsonStep{kind: 'k', key: key})
				i = j + 1
			default:
				j := i
				for j < len(s) && isWordByte(s[j]) {
					j++
				}
				if j == i {
					return nil, false, false
				}
				steps = append(steps, jsonStep{kind: 'k', key: s[i:j]})
				i = j
			}
		case '[':
			end := strings.IndexByte(s[i:], ']')
			if end < 0 {
				return nil, false, false
			}
			inner := strings.TrimSpace(s[i+1 : i+end])
			if inner == "*" {
				steps = append(steps, jsonStep{kind: 'I'})
				wild = true
			} else if n, err := strconv.Atoi(inner); err == nil && n >= 0 {
				steps = append(steps, jsonStep{kind: 'i', idx: n})
			} else {
				return nil, false, false
			}
			i += end + 1
		default:
			return nil, false, false
		}
	}
	return steps, wild, true
}

// jsonWalk 返回 doc 中路径匹配的所有值。
func jsonWalk(doc any, steps []jsonStep) []any {
	cur := []any{doc}
	for _, st := range steps {
		var next []any
		for _, v := range cur {
			switch x := v.(type) {
			case map[string]any:
				switch st.kind {
				case 'k':
					if e, ok := x[st.key]; ok {
						next = append(next, e)
					}
				case 'K':
					for _, k := range jsonKeys(x) {
						next = append(next, x[k])
					}
				}
			case []any:
				switch st.kind {
				case 'i':
					if st.idx < len(x) {
						next = append(next, x[st.idx])
					}
				case 'I':
					next = append(next, x...)
				}
			}
		}
		cur = next
	}
	return cur
}

func jsonDocArg(fn string, pos int, v sqlVal) (any, error) {
	doc, ok := parseJSON(sv(v))
	if !ok {
		return nil, newErr(3141, "22032", "Invalid JSON text in argument %d to function %s", pos, strings.ToLower(fn))
	}
	return doc, nil
}

func jsonPathArg(fn string, v sqlVal) ([]jsonStep, bool, error) {
	steps, wild, ok := parseJSONPath(sv(v))
	if !ok {
		return nil, false, newErr(3143, "42000", "Invalid JSON path expression in function %s", strings.ToLower(fn))
	}
	return steps, wild, nil
}

// jsonUnquote 去掉 JSON 字符串的引号，其余原样返回。
func jsonUnquote(v sqlVal) sqlVal {
	s := sv(v)
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		var out string
		if json.Unmarshal([]byte(s), &out) == nil {
			return strVal(out)
		}
	}
	return strVal(s)
}

// sqlToJSON 把值转为 JSON 值：带 j 标记的是 JSON 文本，其余按类型转换。
func sqlToJSON(v sqlVal) any {
	switch v.k {
	case kNull:
		return nil
	case kInt, kDec, kFloat:
		return json.Number(sv(v))
	}
	if v.j {
		if doc, ok := parseJSON(v.s); ok {
			return doc
		}
	}
	return v.s
}

// jsonScalar 把带 j 标记的值转为 SQL 值用于比较：字符串、数字、布尔取其值，其余按文本。
func jsonScalar(v sqlVal) sqlVal {
	if !v.j {
		return v
	}
	doc, ok := parseJSON(v.s)
	if !ok {
		return strVal(v.s)
	}
	switch x := doc.(type) {
	case string:
		return strVal(x)
	case json.Number:
		if n, ok := parseNum(x.String()); ok {
			return n
		}
	case bool:
		return boolVal(x)
	}
	return strVal(v.s)
}

// jsonContains 判断 target 是否包含 cand，规则同 MySQL 的 JSON_CONTAINS。
func jsonContains(target, cand any) bool {
	switch c := cand.(type) {
	case map[string]any:
		t, ok := target.(map[string]any)
		if !ok {
			return false
		}
		for k, cv := range c {
			tv, ok := t[k]
			if !ok || !jsonContains(tv, cv) {
				return false
			}
		}
		return true
	case []any:
		t, ok := target.([]any)
		if !ok {
			return false
		}
		for _, ce := range c {
			if !slices.ContainsFunc(t, func(te any) bool { return jsonContains(te, ce) }) {
				return false
			}
		}
		return true
	}
	if t, ok := target.([]any); ok {
		return slices.ContainsFunc(t, func(te any) bool { return jsonContains(te, cand) })
	}
	return jsonScalarEqual(target, cand)
}

func jsonScalarEqual(a, b any) bool {
	x, ok1 := a.(json.Number)
	y, ok2 := b.(json.Number)
	if ok1 && ok2 {
		f, err1 := x.Float64()
		g, err2 := y.Float64()
		return err1 == nil && err2 == nil && f == g
	}
	switch a.(type) {
	case map[string]any, []any:
		return false
	}
	return a == b
}

// jsonFunc 计算 JSON_ 开头的函数。name 已大写，参数个数已检查，NULL 已按 nullTolerant 处理。
func jsonFunc(name string, a []sqlVal) (sqlVal, error) {
	switch name {
	case "JSON_VALID":
		_, ok := parseJSON(sv(a[0]))
		return boolVal(ok), nil
	case "JSON_QUOTE":
		return jsonVal(jsonQuote(sv(a[0]))), nil
	case "JSON_UNQUOTE":
		return jsonUnquote(a[0]), nil
	case "JSON_ARRAY":
		list := make([]any, len(a))
		for i, v := range a {
			list[i] = sqlToJSON(v)
		}
		return fitJSON(name, list)
	case "JSON_OBJECT":
		if len(a)%2 != 0 {
			return nullVal(), newErr(1582, "42000", "Incorrect parameter count in the call to native function '%s'", name)
		}
		obj := make(map[string]any, len(a)/2)
		for i := 0; i < len(a); i += 2 {
			if a[i].k == kNull {
				return nullVal(), newErr(3158, "22032", "JSON documents may not contain NULL member names")
			}
			obj[sv(a[i])] = sqlToJSON(a[i+1])
		}
		return fitJSON(name, obj)
	}

	doc, err := jsonDocArg(name, 1, a[0])
	if err != nil {
		return nullVal(), err
	}
	switch name {
	case "JSON_TYPE":
		switch x := doc.(type) {
		case map[string]any:
			return strVal("OBJECT"), nil
		case []any:
			return strVal("ARRAY"), nil
		case string:
			return strVal("STRING"), nil
		case bool:
			return strVal("BOOLEAN"), nil
		case json.Number:
			if strings.ContainsAny(x.String(), ".eE") {
				return strVal("DOUBLE"), nil
			}
			return strVal("INTEGER"), nil
		}
		return strVal("NULL"), nil

	case "JSON_EXTRACT", "JSON_VALUE":
		var out []any
		wild := len(a) > 2
		for _, p := range a[1:] {
			steps, w, err := jsonPathArg(name, p)
			if err != nil {
				return nullVal(), err
			}
			wild = wild || w
			out = append(out, jsonWalk(doc, steps)...)
		}
		switch {
		case len(out) == 0:
			return nullVal(), nil
		case name == "JSON_VALUE":
			if out[0] == nil {
				return nullVal(), nil
			}
			return jsonUnquote(jsonVal(jsonText(out[0]))), nil
		case wild:
			return fitJSON(name, out)
		}
		return fitJSON(name, out[0])

	case "JSON_LENGTH", "JSON_KEYS":
		target := []any{doc}
		if len(a) == 2 {
			steps, _, err := jsonPathArg(name, a[1])
			if err != nil {
				return nullVal(), err
			}
			target = jsonWalk(doc, steps)
		}
		if len(target) == 0 {
			return nullVal(), nil
		}
		switch x := target[0].(type) {
		case map[string]any:
			if name == "JSON_LENGTH" {
				return intVal(int64(len(x))), nil
			}
			keys := make([]any, 0, len(x))
			for _, k := range jsonKeys(x) {
				keys = append(keys, k)
			}
			return fitJSON(name, keys)
		case []any:
			if name == "JSON_LENGTH" {
				return intVal(int64(len(x))), nil
			}
			return nullVal(), nil
		}
		if name == "JSON_LENGTH" {
			return intVal(1), nil
		}
		return nullVal(), nil

	case "JSON_CONTAINS":
		cand, err := jsonDocArg(name, 2, a[1])
		if err != nil {
			return nullVal(), err
		}
		target := []any{doc}
		if len(a) == 3 {
			steps, _, err := jsonPathArg(name, a[2])
			if err != nil {
				return nullVal(), err
			}
			target = jsonWalk(doc, steps)
		}
		if len(target) == 0 {
			return nullVal(), nil
		}
		return boolVal(jsonContains(target[0], cand)), nil

	case "JSON_CONTAINS_PATH":
		mode := strings.ToLower(sv(a[1]))
		if mode != "one" && mode != "all" {
			return nullVal(), newErr(3145, "42000", "The oneOrAll argument to %s may take these values: 'one' or 'all'", strings.ToLower(name))
		}
		found := 0
		for _, p := range a[2:] {
			steps, _, err := jsonPathArg(name, p)
			if err != nil {
				return nullVal(), err
			}
			if len(jsonWalk(doc, steps)) > 0 {
				found++
			}
		}
		return boolVal(found > 0 && (mode == "one" || found == len(a)-2)), nil
	}
	return nullVal(), newErr(1305, "42000", "FUNCTION %s does not exist", name)
}

// fitJSON 输出 JSON 值，结果不能超过 maxExprStrLen。
func fitJSON(name string, v any) (sqlVal, error) {
	s := jsonText(v)
	if len(s) > maxExprStrLen {
		return nullVal(), strTooLong(name)
	}
	return jsonVal(s), nil
}
