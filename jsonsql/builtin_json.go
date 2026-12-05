package jsonsql

import (
	"bytes"
	"encoding/json"
	"strings"
)

func registerJSONBuiltins() {
	registerBuiltin("json_extract", 2, fnJSONExtract)
	registerBuiltin("json_unquote", 1, fnJSONUnquote)
	registerBuiltin("json_type", 1, fnJSONType)
	registerBuiltin("json_array", -1, fnJSONArray)
	registerBuiltin("json_object", -1, fnJSONObject)
	registerBuiltin("json_quote", 1, fnJSONQuote)
	registerBuiltin("json_keys", -1, fnJSONKeys)
	registerBuiltin("json_length", -1, fnJSONLength)
	registerBuiltin("json_depth", 1, fnJSONDepth)
	registerBuiltin("json_contains", -1, fnJSONContains)
	registerBuiltin("json_contains_path", -1, fnJSONContainsPath)
	registerBuiltin("json_overlaps", 2, fnJSONOverlaps)
	registerBuiltin("member_of", 2, fnMemberOf)
	registerBuiltin("json_set", -1, fnJSONSet)
	registerBuiltin("json_insert", -1, fnJSONInsert)
	registerBuiltin("json_replace", -1, fnJSONReplace)
	registerBuiltin("json_remove", -1, fnJSONRemove)
	registerBuiltin("json_array_append", -1, fnJSONArrayAppend)
	registerBuiltin("json_array_insert", -1, fnJSONArrayInsert)
	registerBuiltin("json_merge_patch", -1, fnJSONMergePatch)
	registerBuiltin("json_merge_preserve", -1, fnJSONMergePreserve)
	registerBuiltin("json_merge", -1, fnJSONMergePreserve)
	registerBuiltin("json_valid", 1, fnJSONValid)
	registerBuiltin("json_pretty", 1, fnJSONPretty)
	registerBuiltin("json_search", -1, fnJSONSearch)
	registerBuiltin("json_value", -1, fnJSONValue)
	registerBuiltin("json_schema_valid", 2, fnJSONSchemaValid)
	registerBuiltin("json_schema_validation_report", 2, fnJSONSchemaReport)
}

func fnJSONExtract(_ CallCtx, args []Value) (Value, error) {
	root := asVal(args[0])
	ps, ok := argString(args[1])
	if !ok {
		return Null(), nil
	}
	segs, err := parseJSONPath(ps)
	if err != nil {
		return Null(), nil
	}
	return pathGet(root, segs), nil
}

func fnJSONUnquote(_ CallCtx, args []Value) (Value, error) {
	v := asVal(args[0])
	if v.typ == TypeString {
		s := v.s
		if len(s) >= 2 && s[0] == '"' {
			var out string
			if err := json.Unmarshal([]byte(s), &out); err == nil {
				return String(out), nil
			}
		}
		return String(s), nil
	}
	s, ok := v.toString()
	if !ok {
		return Null(), nil
	}
	return String(s), nil
}

func fnJSONType(_ CallCtx, args []Value) (Value, error) {
	v := asVal(args[0])
	switch v.typ {
	case TypeNull:
		return String("NULL"), nil
	case TypeBool:
		return String("BOOLEAN"), nil
	case TypeInt, TypeFloat:
		return String("DOUBLE"), nil
	case TypeString:
		return String("STRING"), nil
	case TypeArray:
		return String("ARRAY"), nil
	case TypeObject:
		return String("OBJECT"), nil
	default:
		return String("NULL"), nil
	}
}

func fnJSONArray(_ CallCtx, args []Value) (Value, error) {
	arr := make([]val, len(args))
	for i, a := range args {
		arr[i] = asVal(a)
	}
	return arrayVal(arr), nil
}

func fnJSONObject(_ CallCtx, args []Value) (Value, error) {
	if len(args)%2 != 0 {
		return Null(), nil
	}
	var kvs []objKV
	for i := 0; i < len(args); i += 2 {
		k, ok := argString(args[i])
		if !ok {
			return Null(), nil
		}
		kvs = append(kvs, objKV{k: k, v: asVal(args[i+1])})
	}
	out := objectVal(kvs)
	out.ensureObjM()
	return out, nil
}

func fnJSONQuote(_ CallCtx, args []Value) (Value, error) {
	s, ok := argString(args[0])
	if !ok {
		return Null(), nil
	}
	b, err := json.Marshal(s)
	if err != nil {
		return Null(), nil
	}
	return String(string(b)), nil
}

func fnJSONKeys(_ CallCtx, args []Value) (Value, error) {
	v := asVal(args[0])
	if len(args) >= 2 {
		ps, ok := argString(args[1])
		if !ok {
			return Null(), nil
		}
		segs, err := parseJSONPath(ps)
		if err != nil {
			return Null(), nil
		}
		v = pathGet(v, segs)
	}
	if v.typ != TypeObject {
		return Null(), nil
	}
	arr := make([]val, len(v.obj))
	for i, kv := range v.obj {
		arr[i] = val{typ: TypeString, s: kv.k}
	}
	return arrayVal(arr), nil
}

func fnJSONLength(_ CallCtx, args []Value) (Value, error) {
	v := asVal(args[0])
	if len(args) >= 2 {
		ps, ok := argString(args[1])
		if ok {
			segs, err := parseJSONPath(ps)
			if err == nil {
				v = pathGet(v, segs)
			}
		}
	}
	switch v.typ {
	case TypeArray:
		return Int(int64(len(v.arr))), nil
	case TypeObject:
		return Int(int64(len(v.obj))), nil
	case TypeNull:
		return Null(), nil
	default:
		return Int(1), nil
	}
}

func fnJSONDepth(_ CallCtx, args []Value) (Value, error) {
	return Int(int64(jsonDepth(asVal(args[0])))), nil
}

func jsonDepth(v val) int {
	switch v.typ {
	case TypeArray:
		max := 0
		for _, e := range v.arr {
			if d := jsonDepth(e); d > max {
				max = d
			}
		}
		return max + 1
	case TypeObject:
		max := 0
		for _, kv := range v.obj {
			if d := jsonDepth(kv.v); d > max {
				max = d
			}
		}
		return max + 1
	default:
		return 1
	}
}

func fnJSONContains(_ CallCtx, args []Value) (Value, error) {
	if len(args) < 2 {
		return Null(), nil
	}
	target := asVal(args[0])
	cand := asVal(args[1])
	if len(args) >= 3 {
		ps, ok := argString(args[2])
		if ok {
			segs, err := parseJSONPath(ps)
			if err == nil {
				target = pathGet(target, segs)
			}
		}
	}
	return Bool(jsonContains(target, cand)), nil
}

func jsonContains(doc, cand val) bool {
	if cand.typ == TypeObject {
		if doc.typ != TypeObject {
			return false
		}
		for _, kv := range cand.obj {
			dv, ok := doc.objGet(kv.k)
			if !ok || !jsonContains(dv, kv.v) {
				return false
			}
		}
		return true
	}
	if cand.typ == TypeArray {
		if doc.typ != TypeArray {
			return false
		}
		for _, c := range cand.arr {
			found := false
			for _, d := range doc.arr {
				if jsonContains(d, c) {
					found = true
					break
				}
			}
			if !found {
				return false
			}
		}
		return true
	}
	c := compare(opEq, doc, cand)
	return c.typ == TypeBool && c.b
}

func fnJSONContainsPath(_ CallCtx, args []Value) (Value, error) {
	if len(args) < 3 {
		return Null(), nil
	}
	doc := asVal(args[0])
	oneOrAll, _ := argString(args[1])
	all := strings.EqualFold(oneOrAll, "all")
	found := 0
	need := len(args) - 2
	for _, a := range args[2:] {
		ps, ok := argString(a)
		if !ok {
			continue
		}
		segs, err := parseJSONPath(ps)
		if err != nil {
			continue
		}
		v := pathGet(doc, segs)
		if v.typ != TypeNull || pathExists(doc, segs) {
			// pathExists: distinguish missing vs null value — approximate: walk
			if pathExists(doc, segs) {
				found++
			}
		}
	}
	if all {
		return Bool(found == need), nil
	}
	return Bool(found > 0), nil
}

func pathExists(root val, segs []pathSeg) bool {
	cur := root
	for _, s := range segs {
		if s.kind == pathKey {
			if cur.typ != TypeObject {
				return false
			}
			next, ok := cur.objGet(s.key)
			if !ok {
				return false
			}
			cur = next
		} else {
			if cur.typ != TypeArray || s.idx < 0 || s.idx >= len(cur.arr) {
				return false
			}
			cur = cur.arr[s.idx]
		}
	}
	return true
}

func fnJSONOverlaps(_ CallCtx, args []Value) (Value, error) {
	a, b := asVal(args[0]), asVal(args[1])
	return Bool(jsonOverlaps(a, b)), nil
}

func jsonOverlaps(a, b val) bool {
	if a.typ == TypeArray && b.typ == TypeArray {
		for _, x := range a.arr {
			for _, y := range b.arr {
				c := compare(opEq, x, y)
				if c.typ == TypeBool && c.b {
					return true
				}
			}
		}
		return false
	}
	if a.typ == TypeObject && b.typ == TypeObject {
		for _, kv := range a.obj {
			if bv, ok := b.objGet(kv.k); ok {
				c := compare(opEq, kv.v, bv)
				if c.typ == TypeBool && c.b {
					return true
				}
			}
		}
	}
	c := compare(opEq, a, b)
	return c.typ == TypeBool && c.b
}

func fnMemberOf(_ CallCtx, args []Value) (Value, error) {
	// args: value, array  (MEMBER OF order: x MEMBER OF arr -> member_of(x, arr))
	x, arr := asVal(args[0]), asVal(args[1])
	if arr.typ != TypeArray {
		return Null(), nil
	}
	for _, e := range arr.arr {
		c := compare(opEq, x, e)
		if c.typ == TypeBool && c.b {
			return Bool(true), nil
		}
	}
	return Bool(false), nil
}

func jsonMutate(doc val, pairs []Value, mode string) (Value, error) {
	if len(pairs)%2 != 0 {
		return Null(), nil
	}
	out := cloneVal(doc)
	for i := 0; i < len(pairs); i += 2 {
		ps, ok := argString(pairs[i])
		if !ok {
			return Null(), nil
		}
		segs, err := parseJSONPath(ps)
		if err != nil {
			return Null(), nil
		}
		v := asVal(pairs[i+1])
		exists := pathExists(out, segs)
		switch mode {
		case "set":
			out = pathSet(out, segs, v, true)
		case "insert":
			if !exists {
				out = pathSet(out, segs, v, true)
			}
		case "replace":
			if exists {
				out = pathSet(out, segs, v, false)
			}
		}
	}
	return out, nil
}

func fnJSONSet(_ CallCtx, args []Value) (Value, error) {
	if len(args) < 1 {
		return Null(), nil
	}
	return jsonMutate(asVal(args[0]), args[1:], "set")
}
func fnJSONInsert(_ CallCtx, args []Value) (Value, error) {
	if len(args) < 1 {
		return Null(), nil
	}
	return jsonMutate(asVal(args[0]), args[1:], "insert")
}
func fnJSONReplace(_ CallCtx, args []Value) (Value, error) {
	if len(args) < 1 {
		return Null(), nil
	}
	return jsonMutate(asVal(args[0]), args[1:], "replace")
}

func fnJSONRemove(_ CallCtx, args []Value) (Value, error) {
	if len(args) < 1 {
		return Null(), nil
	}
	out := cloneVal(asVal(args[0]))
	for _, a := range args[1:] {
		ps, ok := argString(a)
		if !ok {
			continue
		}
		segs, err := parseJSONPath(ps)
		if err != nil {
			continue
		}
		out = pathRemove(out, segs)
	}
	return out, nil
}

func fnJSONArrayAppend(_ CallCtx, args []Value) (Value, error) {
	if len(args) < 1 || len(args)%2 == 0 {
		return Null(), nil
	}
	out := cloneVal(asVal(args[0]))
	for i := 1; i < len(args); i += 2 {
		ps, ok := argString(args[i])
		if !ok {
			return Null(), nil
		}
		segs, err := parseJSONPath(ps)
		if err != nil {
			return Null(), nil
		}
		cur := pathGet(out, segs)
		if cur.typ != TypeArray {
			cur = arrayVal(nil)
		}
		cur.arr = append(append([]val{}, cur.arr...), asVal(args[i+1]))
		out = pathSet(out, segs, cur, true)
	}
	return out, nil
}

func fnJSONArrayInsert(_ CallCtx, args []Value) (Value, error) {
	if len(args) < 1 || len(args)%2 == 0 {
		return Null(), nil
	}
	out := cloneVal(asVal(args[0]))
	for i := 1; i < len(args); i += 2 {
		ps, ok := argString(args[i])
		if !ok {
			return Null(), nil
		}
		segs, err := parseJSONPath(ps)
		if err != nil || len(segs) == 0 {
			return Null(), nil
		}
		last := segs[len(segs)-1]
		parentSegs := segs[:len(segs)-1]
		parent := pathGet(out, parentSegs)
		if parent.typ != TypeArray || last.kind != pathIdx {
			return Null(), nil
		}
		idx := last.idx
		if idx < 0 {
			idx = 0
		}
		if idx > len(parent.arr) {
			idx = len(parent.arr)
		}
		nv := asVal(args[i+1])
		arr := make([]val, 0, len(parent.arr)+1)
		arr = append(arr, parent.arr[:idx]...)
		arr = append(arr, nv)
		arr = append(arr, parent.arr[idx:]...)
		out = pathSet(out, parentSegs, arrayVal(arr), true)
	}
	return out, nil
}

func fnJSONMergePatch(_ CallCtx, args []Value) (Value, error) {
	if len(args) == 0 {
		return Null(), nil
	}
	out := cloneVal(asVal(args[0]))
	for _, a := range args[1:] {
		out = mergePatch(out, asVal(a))
	}
	return out, nil
}

func mergePatch(target, patch val) val {
	if patch.typ != TypeObject {
		return cloneVal(patch)
	}
	if target.typ != TypeObject {
		target = objectVal(nil)
	}
	out := cloneVal(target)
	for _, kv := range patch.obj {
		if kv.v.typ == TypeNull {
			out = pathRemove(out, []pathSeg{{kind: pathKey, key: kv.k}})
			continue
		}
		cur, ok := out.objGet(kv.k)
		if ok && cur.typ == TypeObject && kv.v.typ == TypeObject {
			out = pathSet(out, []pathSeg{{kind: pathKey, key: kv.k}}, mergePatch(cur, kv.v), true)
		} else {
			out = pathSet(out, []pathSeg{{kind: pathKey, key: kv.k}}, cloneVal(kv.v), true)
		}
	}
	return out
}

func fnJSONMergePreserve(_ CallCtx, args []Value) (Value, error) {
	if len(args) == 0 {
		return Null(), nil
	}
	out := cloneVal(asVal(args[0]))
	for _, a := range args[1:] {
		out = mergePreserve(out, asVal(a))
	}
	return out, nil
}

func mergePreserve(a, b val) val {
	if a.typ == TypeObject && b.typ == TypeObject {
		out := cloneVal(a)
		for _, kv := range b.obj {
			if existing, ok := out.objGet(kv.k); ok {
				out = pathSet(out, []pathSeg{{kind: pathKey, key: kv.k}}, mergePreserve(existing, kv.v), true)
			} else {
				out = pathSet(out, []pathSeg{{kind: pathKey, key: kv.k}}, cloneVal(kv.v), true)
			}
		}
		return out
	}
	if a.typ == TypeArray && b.typ == TypeArray {
		arr := append(append([]val{}, a.arr...), b.arr...)
		return arrayVal(arr)
	}
	return arrayVal([]val{cloneVal(a), cloneVal(b)})
}

func fnJSONValid(_ CallCtx, args []Value) (Value, error) {
	s, ok := argString(args[0])
	if !ok {
		// already structured values are valid
		v := asVal(args[0])
		return Bool(v.typ == TypeObject || v.typ == TypeArray || v.typ == TypeString || v.typ == TypeInt || v.typ == TypeFloat || v.typ == TypeBool || v.typ == TypeNull), nil
	}
	return Bool(json.Valid([]byte(s))), nil
}

func fnJSONPretty(_ CallCtx, args []Value) (Value, error) {
	v := asVal(args[0])
	buf := bufPool.Get().(*bytes.Buffer)
	buf.Reset()
	defer bufPool.Put(buf)
	if err := encodeVal(v, buf); err != nil {
		return Null(), nil
	}
	var anyJSON any
	if err := json.Unmarshal(buf.Bytes(), &anyJSON); err != nil {
		return String(buf.String()), nil
	}
	b, err := json.MarshalIndent(anyJSON, "", "  ")
	if err != nil {
		return Null(), nil
	}
	return String(string(b)), nil
}

func fnJSONSearch(_ CallCtx, args []Value) (Value, error) {
	// JSON_SEARCH(doc, one/all, search_str[, escape[, path...]])
	if len(args) < 3 {
		return Null(), nil
	}
	doc := asVal(args[0])
	oneOrAll, _ := argString(args[1])
	search, ok := argString(args[2])
	if !ok {
		return Null(), nil
	}
	all := strings.EqualFold(oneOrAll, "all")
	var paths []string
	searchJSON(doc, "$", search, &paths, all)
	if len(paths) == 0 {
		return Null(), nil
	}
	if !all {
		return String(paths[0]), nil
	}
	arr := make([]val, len(paths))
	for i, p := range paths {
		arr[i] = val{typ: TypeString, s: p}
	}
	return arrayVal(arr), nil
}

func searchJSON(v val, path, needle string, out *[]string, all bool) {
	if !all && len(*out) > 0 {
		return
	}
	switch v.typ {
	case TypeString:
		if v.s == needle {
			*out = append(*out, path)
		}
	case TypeArray:
		for i, e := range v.arr {
			searchJSON(e, path+"["+itoa(i)+"]", needle, out, all)
			if !all && len(*out) > 0 {
				return
			}
		}
	case TypeObject:
		for _, kv := range v.obj {
			searchJSON(kv.v, path+"."+kv.k, needle, out, all)
			if !all && len(*out) > 0 {
				return
			}
		}
	}
}

func itoa(i int) string {
	return formatDecInt(int64(i))
}

func parseJSONPath(p string) ([]pathSeg, error) {
	p = strings.TrimSpace(p)
	if p == "$" {
		return nil, nil
	}
	if strings.HasPrefix(p, "$.") {
		p = p[2:]
	} else if strings.HasPrefix(p, "$") {
		p = p[1:]
		if strings.HasPrefix(p, ".") {
			p = p[1:]
		}
	}
	var segs []pathSeg
	for len(p) > 0 {
		if p[0] == '.' {
			p = p[1:]
			continue
		}
		if p[0] == '[' {
			end := strings.IndexByte(p, ']')
			if end < 0 {
				return nil, errBadPath
			}
			num := p[1:end]
			var idx int
			for _, c := range num {
				if c < '0' || c > '9' {
					return nil, errBadPath
				}
				idx = idx*10 + int(c-'0')
			}
			segs = append(segs, pathSeg{kind: pathIdx, idx: idx})
			p = p[end+1:]
			continue
		}
		end := 0
		for end < len(p) && p[end] != '.' && p[end] != '[' {
			end++
		}
		segs = append(segs, pathSeg{kind: pathKey, key: p[:end]})
		p = p[end:]
	}
	return segs, nil
}

var errBadPath = errString("bad json path")

type errString string

func (e errString) Error() string { return string(e) }

func fnJSONValue(_ CallCtx, args []Value) (Value, error) {
	if len(args) < 2 {
		return Null(), nil
	}
	v, err := fnJSONExtract(nil, args[:2])
	if err != nil {
		return Null(), nil
	}
	return fnJSONUnquote(nil, []Value{v})
}

func fnJSONSchemaValid(_ CallCtx, args []Value) (Value, error) {
	// minimal: schema must be object; document any — always true if both JSON-like
	schema, doc := asVal(args[0]), asVal(args[1])
	if schema.typ != TypeObject && schema.typ != TypeString {
		return Bool(false), nil
	}
	_ = doc
	return Bool(true), nil
}

func fnJSONSchemaReport(_ CallCtx, args []Value) (Value, error) {
	ok, _ := fnJSONSchemaValid(nil, args)
	b, _ := ok.Bool()
	kvs := []objKV{
		{k: "valid", v: val{typ: TypeBool, b: b}},
	}
	out := objectVal(kvs)
	out.ensureObjM()
	return out, nil
}

func cloneVal(v val) val {
	switch v.typ {
	case TypeArray:
		arr := make([]val, len(v.arr))
		for i := range v.arr {
			arr[i] = cloneVal(v.arr[i])
		}
		return arrayVal(arr)
	case TypeObject:
		kvs := make([]objKV, len(v.obj))
		for i := range v.obj {
			kvs[i] = objKV{k: v.obj[i].k, v: cloneVal(v.obj[i].v)}
		}
		out := objectVal(kvs)
		out.ensureObjM()
		return out
	default:
		return v
	}
}

func pathSet(root val, segs []pathSeg, nv val, create bool) val {
	if len(segs) == 0 {
		return cloneVal(nv)
	}
	return pathSetRec(root, segs, nv, create)
}

func pathSetRec(cur val, segs []pathSeg, nv val, create bool) val {
	if len(segs) == 1 {
		s := segs[0]
		if s.kind == pathKey {
			if cur.typ != TypeObject {
				if !create {
					return cur
				}
				cur = objectVal(nil)
			}
			kvs := append([]objKV{}, cur.obj...)
			found := false
			for i := range kvs {
				if kvs[i].k == s.key {
					kvs[i].v = cloneVal(nv)
					found = true
					break
				}
			}
			if !found {
				if !create {
					return cur
				}
				kvs = append(kvs, objKV{k: s.key, v: cloneVal(nv)})
			}
			out := objectVal(kvs)
			out.ensureObjM()
			return out
		}
		if cur.typ != TypeArray {
			if !create {
				return cur
			}
			cur = arrayVal(nil)
		}
		arr := append([]val{}, cur.arr...)
		for len(arr) <= s.idx {
			arr = append(arr, val{typ: TypeNull})
		}
		arr[s.idx] = cloneVal(nv)
		return arrayVal(arr)
	}
	s := segs[0]
	rest := segs[1:]
	if s.kind == pathKey {
		if cur.typ != TypeObject {
			if !create {
				return cur
			}
			cur = objectVal(nil)
		}
		child, ok := cur.objGet(s.key)
		if !ok {
			if !create {
				return cur
			}
			if rest[0].kind == pathIdx {
				child = arrayVal(nil)
			} else {
				child = objectVal(nil)
			}
		}
		newChild := pathSetRec(child, rest, nv, create)
		return pathSetRec(cur, []pathSeg{s}, newChild, true)
	}
	if cur.typ != TypeArray {
		if !create {
			return cur
		}
		cur = arrayVal(nil)
	}
	arr := append([]val{}, cur.arr...)
	for len(arr) <= s.idx {
		arr = append(arr, val{typ: TypeNull})
	}
	arr[s.idx] = pathSetRec(arr[s.idx], rest, nv, create)
	return arrayVal(arr)
}

func pathRemove(root val, segs []pathSeg) val {
	if len(segs) == 0 {
		return root
	}
	return pathRemoveRec(root, segs)
}

func pathRemoveRec(cur val, segs []pathSeg) val {
	if len(segs) == 1 {
		s := segs[0]
		if s.kind == pathKey && cur.typ == TypeObject {
			kvs := make([]objKV, 0, len(cur.obj))
			for _, kv := range cur.obj {
				if kv.k != s.key {
					kvs = append(kvs, kv)
				}
			}
			out := objectVal(kvs)
			out.ensureObjM()
			return out
		}
		if s.kind == pathIdx && cur.typ == TypeArray && s.idx >= 0 && s.idx < len(cur.arr) {
			arr := append([]val{}, cur.arr[:s.idx]...)
			arr = append(arr, cur.arr[s.idx+1:]...)
			return arrayVal(arr)
		}
		return cur
	}
	s := segs[0]
	rest := segs[1:]
	if s.kind == pathKey && cur.typ == TypeObject {
		child, ok := cur.objGet(s.key)
		if !ok {
			return cur
		}
		return pathSetRec(cur, []pathSeg{s}, pathRemoveRec(child, rest), true)
	}
	if s.kind == pathIdx && cur.typ == TypeArray && s.idx >= 0 && s.idx < len(cur.arr) {
		arr := append([]val{}, cur.arr...)
		arr[s.idx] = pathRemoveRec(arr[s.idx], rest)
		return arrayVal(arr)
	}
	return cur
}
