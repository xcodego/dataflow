package jsonsql

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"dataflow/app"

	"go.uber.org/zap"
)

func TestMain(m *testing.M) {
	app.Logger = zap.NewNop()
	m.Run()
}

func mustCompileRun(t *testing.T, sql string, in string, udfs map[string]UDF) string {
	t.Helper()
	eng := New()
	for n, f := range udfs {
		if err := eng.Register(n, f); err != nil {
			t.Fatalf("register %s: %v", n, err)
		}
	}
	eng.Freeze()
	p, err := eng.Compile(sql)
	if err != nil {
		t.Fatalf("compile: %v\nsql=%s", err, sql)
	}
	eng.SetPlan(p)
	out, err := eng.Run([]byte(in))
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	return string(out)
}

func TestBasicProjectFilter(t *testing.T) {
	in := `[{"id":1,"a":2,"b":3},{"id":2,"a":1,"b":1}]`
	out := mustCompileRun(t, `SELECT id, a + b AS c WHERE a > 1`, in, nil)
	want := `[{"id":1,"c":5}]`
	assertJSONEq(t, want, out)
}

func TestPathAndArrayIndex(t *testing.T) {
	in := `[{"payload":{"user":{"name":"Ann","age":20}},"tags":["a","b"]}]`
	out := mustCompileRun(t,
		`SELECT payload.user.name AS name, tags[0] AS first_tag WHERE payload.user.age >= 18`,
		in, nil)
	assertJSONEq(t, `[{"name":"Ann","first_tag":"a"}]`, out)
}

func TestCastAndFunctions(t *testing.T) {
	in := `[{"a":10,"name":"Ann"}]`
	out := mustCompileRun(t,
		`SELECT CAST(a AS CHAR) AS a_str, cast(a, 'signed') AS a_i, upper(name) AS name_u, concat(name, '-', CAST(a AS CHAR)) AS x`,
		in, nil)
	assertJSONEq(t, `[{"a_str":"10","a_i":10,"name_u":"ANN","x":"Ann-10"}]`, out)
}

func TestCDCDeleteCoalesce(t *testing.T) {
	in := `[
	  {"op":"c","after":{"id":1,"name":"A"},"before":null,"ts_ms":1},
	  {"op":"d","after":null,"before":{"id":2,"name":"B"},"ts_ms":2}
	]`
	sql := `SELECT coalesce(after.id, before.id) AS id,
	               coalesce(after.name, before.name) AS name,
	               op AS __op,
	               ts_ms AS __ts
	        WHERE op = 'c' OR op = 'd'`
	out := mustCompileRun(t, sql, in, nil)
	assertJSONEq(t, `[{"id":1,"name":"A","__op":"c","__ts":1},{"id":2,"name":"B","__op":"d","__ts":2}]`, out)
}

func TestUDFAndNullOnError(t *testing.T) {
	in := `[{"n":1},{"n":2}]`
	udfs := map[string]UDF{
		"boom": func(_ CallCtx, args []Value) (Value, error) {
			v := asVal(args[0])
			if v.i == 2 {
				return nil, errString("fail")
			}
			return Int(v.i * 10), nil
		},
	}
	out := mustCompileRun(t, `SELECT boom(n) AS x`, in, udfs)
	assertJSONEq(t, `[{"x":10},{"x":null}]`, out)
}

func TestFreezeAndBuiltinOverride(t *testing.T) {
	eng := New()
	if err := eng.Register("upper", func(CallCtx, []Value) (Value, error) { return String("x"), nil }); err == nil {
		t.Fatal("expected builtin override error")
	}
	if err := eng.Register("my_fn", func(CallCtx, []Value) (Value, error) { return Int(1), nil }); err != nil {
		t.Fatal(err)
	}
	eng.Freeze()
	if err := eng.Register("other", func(CallCtx, []Value) (Value, error) { return Int(1), nil }); err == nil {
		t.Fatal("expected freeze error")
	}
}

func TestCompileFailKeepsOldPlan(t *testing.T) {
	eng := New()
	eng.Freeze()
	p, err := eng.Compile(`SELECT id`)
	if err != nil {
		t.Fatal(err)
	}
	eng.SetPlan(p)
	_, err = eng.Compile(`SELECT id FROM t`)
	if err == nil {
		t.Fatal("expected FROM error")
	}
	if eng.CurrentPlan().Hash() != p.Hash() {
		t.Fatal("plan should stay old")
	}
	out, err := eng.Run([]byte(`[{"id":1}]`))
	if err != nil {
		t.Fatal(err)
	}
	assertJSONEq(t, `[{"id":1}]`, string(out))
}

func TestSingleObjectAndFilterNull(t *testing.T) {
	eng := New()
	eng.Freeze()
	p, _ := eng.Compile(`SELECT id WHERE id > 10`)
	eng.SetPlan(p)
	out, err := eng.Run([]byte(`{"id":1}`))
	if err != nil {
		t.Fatal(err)
	}
	if string(out) != "null" {
		t.Fatalf("got %s", out)
	}
}

func TestEmptyAndFullFilter(t *testing.T) {
	out := mustCompileRun(t, `SELECT id WHERE id > 0`, `[]`, nil)
	assertJSONEq(t, `[]`, out)
	out = mustCompileRun(t, `SELECT id WHERE id > 100`, `[{"id":1}]`, nil)
	assertJSONEq(t, `[]`, out)
}

func TestSelectStar(t *testing.T) {
	out := mustCompileRun(t, `SELECT * WHERE id = 1`, `[{"id":1,"x":2},{"id":2,"x":3}]`, nil)
	assertJSONEq(t, `[{"id":1,"x":2}]`, out)
}

func TestCaseWhen(t *testing.T) {
	out := mustCompileRun(t, `SELECT CASE WHEN a > 1 THEN 'big' ELSE 'small' END AS s`, `[{"a":2},{"a":0}]`, nil)
	assertJSONEq(t, `[{"s":"big"},{"s":"small"}]`, out)
}

func TestRowOrderStable(t *testing.T) {
	in := `[{"id":3},{"id":1},{"id":2}]`
	out := mustCompileRun(t, `SELECT id WHERE id > 0`, in, nil)
	assertJSONEq(t, `[{"id":3},{"id":1},{"id":2}]`, out)
}

func TestRunRows(t *testing.T) {
	eng := New()
	eng.Freeze()
	p, _ := eng.Compile(`SELECT id`)
	eng.SetPlan(p)
	var got []string
	err := eng.RunRows([]byte(`[{"id":1},{"id":2}]`), func(row []byte) error {
		got = append(got, string(row))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || !strings.Contains(got[0], `"id":1`) {
		t.Fatalf("%v", got)
	}
}

func TestWeakSchemaSet(t *testing.T) {
	eng := New()
	eng.Freeze()
	eng.SetWeakSchema(WeakSchema{"id": "int"})
	p, _ := eng.Compile(`SELECT id`)
	eng.SetPlan(p)
	out, err := eng.Run([]byte(`[{"id":1}]`))
	if err != nil {
		t.Fatal(err)
	}
	assertJSONEq(t, `[{"id":1}]`, string(out))
}

func TestQuotedIdent(t *testing.T) {
	out := mustCompileRun(t, "SELECT `order` AS ord", `[{"order":5}]`, nil)
	assertJSONEq(t, `[{"ord":5}]`, out)
}

func TestJSONExtract(t *testing.T) {
	out := mustCompileRun(t, `SELECT json_extract(payload, '$.user.name') AS n`,
		`[{"payload":{"user":{"name":"Z"}}}]`, nil)
	assertJSONEq(t, `[{"n":"Z"}]`, out)
}

func TestWeakSchemaCoerce(t *testing.T) {
	eng := New()
	eng.Freeze()
	eng.SetWeakSchema(WeakSchema{"id": "signed"})
	p, err := eng.Compile(`SELECT id`)
	if err != nil {
		t.Fatal(err)
	}
	eng.SetPlan(p)
	out, err := eng.Run([]byte(`[{"id":"12"}]`))
	if err != nil {
		t.Fatal(err)
	}
	assertJSONEq(t, `[{"id":12}]`, string(out))
}

func TestMoreStringFuncs(t *testing.T) {
	out := mustCompileRun(t, `SELECT length(name) AS n, char_length(name) AS cn, trim(name) AS t, replace(name, 'a', 'A') AS r`,
		`[{"name":" ann "}]`, nil)
	assertJSONEq(t, `[{"n":5,"cn":5,"t":"ann","r":" Ann "}]`, out)
}

func TestParallelPreservesOrder(t *testing.T) {
	rows := make([]map[string]any, parallelThreshold+10)
	for i := range rows {
		rows[i] = map[string]any{"id": i}
	}
	raw, _ := json.Marshal(rows)
	out := mustCompileRun(t, `SELECT id WHERE id >= 0`, string(raw), nil)
	var got []struct {
		ID int `json:"id"`
	}
	if err := json.Unmarshal([]byte(out), &got); err != nil {
		t.Fatal(err)
	}
	if len(got) != len(rows) {
		t.Fatalf("len %d", len(got))
	}
	for i := range got {
		if got[i].ID != i {
			t.Fatalf("order broken at %d: %d", i, got[i].ID)
		}
	}
}

func assertJSONEq(t *testing.T, want, got string) {
	t.Helper()
	var w, g any
	if err := json.Unmarshal([]byte(want), &w); err != nil {
		t.Fatalf("want json: %v", err)
	}
	if err := json.Unmarshal([]byte(got), &g); err != nil {
		t.Fatalf("got json: %v (%s)", err, got)
	}
	wb, _ := json.Marshal(w)
	gb, _ := json.Marshal(g)
	if !bytes.Equal(wb, gb) {
		// column order not guaranteed — compare as maps per row for arrays of objects
		if !jsonSoftEqual(w, g) {
			t.Fatalf("json mismatch\nwant: %s\ngot:  %s", wb, gb)
		}
	}
}

func jsonSoftEqual(a, b any) bool {
	switch av := a.(type) {
	case []any:
		bv, ok := b.([]any)
		if !ok || len(av) != len(bv) {
			return false
		}
		for i := range av {
			if !jsonSoftEqual(av[i], bv[i]) {
				return false
			}
		}
		return true
	case map[string]any:
		bv, ok := b.(map[string]any)
		if !ok || len(av) != len(bv) {
			return false
		}
		for k, v := range av {
			if !jsonSoftEqual(v, bv[k]) {
				return false
			}
		}
		return true
	default:
		ab, _ := json.Marshal(a)
		bb, _ := json.Marshal(b)
		return bytes.Equal(ab, bb)
	}
}
