package jsonsql

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"
)

type caseResult struct {
	Name    string
	Category string
	SQL     string
	OK      bool
	Detail  string
}

func TestAllBuiltinFunctionsCoverage(t *testing.T) {
	eng := New()
	eng.Freeze()
	eng.SetClock(func() time.Time {
		return time.Date(2024, 6, 15, 12, 30, 45, 0, time.UTC)
	})
	eng.SetLocation(time.UTC)
	eng.AllowNondeterministic(true)

	in := `[{
		"id": 7,
		"name": " Ann ",
		"score": 12.6,
		"flag": true,
		"tags": ["red","blue"],
		"payload": {"user":{"name":"Bob","age":30},"meta":{"v":1}},
		"op": "u",
		"before": {"id":7,"name":"Old"},
		"after": {"id":7,"name":"New","amt":100},
		"ts": "2024-06-15 12:30:45",
		"empty": null
	}]`

	// Each entry: name used in SELECT alias must be unique; expr calls the function.
	type fnCase struct {
		name string
		expr string // without AS
	}
	cases := []fnCase{
		// flow
		{"ifnull", "ifnull(empty, 1)"},
		{"coalesce", "coalesce(empty, id, 0)"},
		{"if", "if(id>0,'y','n')"},
		{"nullif", "nullif(id, 0)"},
		{"isnull", "isnull(empty)"},
		{"greatest", "greatest(1, id, 3)"},
		{"least", "least(9, id, 3)"},
		// string
		{"concat", "concat('a', name)"},
		{"concat_ws", "concat_ws('-', id, name)"},
		{"sprintf", "sprintf('%v:%v', id, name)"},
		{"upper", "upper(name)"},
		{"ucase", "ucase('ab')"},
		{"lower", "lower(name)"},
		{"lcase", "lcase('AB')"},
		{"length", "length(name)"},
		{"octet_length", "octet_length(name)"},
		{"char_length", "char_length(name)"},
		{"character_length", "character_length(name)"},
		{"trim", "trim(name)"},
		{"ltrim", "ltrim(name)"},
		{"rtrim", "rtrim(name)"},
		{"replace", "replace(name, 'n', 'N')"},
		{"left", "left(name, 2)"},
		{"right", "right(name, 2)"},
		{"substring", "substring(name, 2, 2)"},
		{"substr", "substr(name, 2, 2)"},
		{"mid", "mid(name, 2, 2)"},
		{"insert", "insert('abcdef', 2, 3, 'X')"},
		{"repeat", "repeat('ab', 2)"},
		{"reverse", "reverse('abc')"},
		{"instr", "instr(name, 'n')"},
		{"locate", "locate('n', name)"},
		{"position", "position('n', name)"},
		{"find_in_set", "find_in_set('blue', 'red,blue')"},
		{"field", "field('b', 'a', 'b', 'c')"},
		{"lpad", "lpad('x', 3, '0')"},
		{"rpad", "rpad('x', 3, '0')"},
		{"space", "space(3)"},
		{"elt", "elt(2, 'a', 'b', 'c')"},
		{"make_set", "make_set(5, 'a', 'b', 'c')"},
		{"substring_index", "substring_index('a.b.c', '.', 2)"},
		{"format", "format(12345.678, 2)"},
		{"quote", "quote('a')"},
		{"ascii", "ascii('A')"},
		{"ord", "ord('A')"},
		{"char", "char(65,66)"},
		{"hex", "hex('A')"},
		{"unhex", "unhex('41')"},
		{"bin", "bin(5)"},
		{"oct", "oct(8)"},
		{"soundex", "soundex('Robert')"},
		// numeric
		{"abs", "abs(-3)"},
		{"ceil", "ceil(1.2)"},
		{"ceiling", "ceiling(1.2)"},
		{"floor", "floor(1.8)"},
		{"round", "round(1.5)"},
		{"truncate", "truncate(1.59, 1)"},
		{"mod", "mod(10, 3)"},
		{"pow", "pow(2, 3)"},
		{"power", "power(2, 3)"},
		{"sqrt", "sqrt(9)"},
		{"exp", "exp(0)"},
		{"ln", "ln(2.718281828)"},
		{"log", "log(100)"},
		{"log10", "log10(100)"},
		{"log2", "log2(8)"},
		{"sign", "sign(-2)"},
		{"sin", "sin(0)"},
		{"cos", "cos(0)"},
		{"tan", "tan(0)"},
		{"asin", "asin(0)"},
		{"acos", "acos(1)"},
		{"atan", "atan(0)"},
		{"atan2", "atan2(0, 1)"},
		{"cot", "cot(1)"},
		{"radians", "radians(180)"},
		{"degrees", "degrees(3.141592653589793)"},
		{"pi", "pi()"},
		{"conv", "conv('ff', 16, 10)"},
		{"crc32", "crc32('a')"},
		{"rand", "rand(1)"},
		{"bit_count", "bit_count(5)"},
		// json
		{"json_extract", "json_extract(payload, '$.user.name')"},
		{"json_unquote", "json_unquote(json_quote('x'))"},
		{"json_type", "json_type(payload)"},
		{"json_array", "json_array(1,2)"},
		{"json_object", "json_object('a',1)"},
		{"json_quote", "json_quote('x')"},
		{"json_keys", "json_keys(payload)"},
		{"json_length", "json_length(tags)"},
		{"json_depth", "json_depth(payload)"},
		{"json_contains", "json_contains(tags, json_array('red'))"},
		{"json_contains_path", "json_contains_path(payload, 'one', '$.user')"},
		{"json_overlaps", "json_overlaps(tags, json_array('red','x'))"},
		{"member_of", "member_of('red', tags)"},
		{"json_set", "json_set(payload, '$.x', 1)"},
		{"json_insert", "json_insert(payload, '$.y', 2)"},
		{"json_replace", "json_replace(payload, '$.user.name', 'Z')"},
		{"json_remove", "json_remove(payload, '$.meta')"},
		{"json_array_append", "json_array_append(tags, '$', 'green')"},
		{"json_array_insert", "json_array_insert(tags, '$[1]', 'x')"},
		{"json_merge_patch", "json_merge_patch(json_object('a',1), json_object('b',2))"},
		{"json_merge_preserve", "json_merge_preserve(json_array(1), json_array(2))"},
		{"json_merge", "json_merge(json_array(1), json_array(2))"},
		{"json_valid", "json_valid('{\"a\":1}')"},
		{"json_pretty", "json_pretty(json_object('a',1))"},
		{"json_search", "json_search(payload, 'one', 'Bob')"},
		{"json_value", "json_value(payload, '$.user.name')"},
		{"json_schema_valid", "json_schema_valid(json_object('type','object'), payload)"},
		{"json_schema_validation_report", "json_schema_validation_report(json_object('type','object'), payload)"},
		// datetime
		{"now", "now()"},
		{"current_timestamp", "current_timestamp()"},
		{"localtime", "localtime()"},
		{"localtimestamp", "localtimestamp()"},
		{"sysdate", "sysdate()"},
		{"curdate", "curdate()"},
		{"current_date", "current_date()"},
		{"curtime", "curtime()"},
		{"current_time", "current_time()"},
		{"utc_date", "utc_date()"},
		{"utc_time", "utc_time()"},
		{"utc_timestamp", "utc_timestamp()"},
		{"unix_timestamp", "unix_timestamp(ts)"},
		{"from_unixtime", "from_unixtime(1718452245)"},
		{"date", "date(ts)"},
		{"time", "time(ts)"},
		{"timestamp", "timestamp(ts)"},
		{"makedate", "makedate(2024, 100)"},
		{"maketime", "maketime(1,2,3)"},
		{"str_to_date", "str_to_date('15-06-2024', '%d-%m-%Y')"},
		{"from_days", "from_days(739000)"},
		{"to_days", "to_days(ts)"},
		{"to_seconds", "to_seconds(ts)"},
		{"sec_to_time", "sec_to_time(3661)"},
		{"time_to_sec", "time_to_sec('01:01:01')"},
		{"date_add", "date_add(ts, 1, 'DAY')"},
		{"adddate", "adddate(ts, 1)"},
		{"date_sub", "date_sub(ts, 1, 'DAY')"},
		{"subdate", "subdate(ts, 1)"},
		{"addtime", "addtime(ts, '01:00:00')"},
		{"subtime", "subtime(ts, '01:00:00')"},
		{"timestampadd", "timestampadd('HOUR', 1, ts)"},
		{"timestampdiff", "timestampdiff('DAY', '2024-06-01', ts)"},
		{"datediff", "datediff(ts, '2024-06-01')"},
		{"timediff", "timediff(ts, '2024-06-15 10:00:00')"},
		{"year", "year(ts)"},
		{"month", "month(ts)"},
		{"day", "day(ts)"},
		{"dayofmonth", "dayofmonth(ts)"},
		{"dayofweek", "dayofweek(ts)"},
		{"dayofyear", "dayofyear(ts)"},
		{"week", "week(ts)"},
		{"weekday", "weekday(ts)"},
		{"weekofyear", "weekofyear(ts)"},
		{"quarter", "quarter(ts)"},
		{"hour", "hour(ts)"},
		{"minute", "minute(ts)"},
		{"second", "second(ts)"},
		{"microsecond", "microsecond(ts)"},
		{"last_day", "last_day(ts)"},
		{"extract", "extract('YEAR', ts)"},
		{"date_format", "date_format(ts, '%Y-%m-%d %H:%i:%s')"},
		{"time_format", "time_format(ts, '%H:%i:%s')"},
		{"get_format", "get_format('DATE', 'ISO')"},
		{"convert_tz", "convert_tz(ts, 'UTC', 'UTC')"},
		{"monthname", "monthname(ts)"},
		{"dayname", "dayname(ts)"},
		// crypto
		{"md5", "md5('a')"},
		{"sha1", "sha1('a')"},
		{"sha", "sha('a')"},
		{"sha2", "sha2('a', 256)"},
		{"to_base64", "to_base64('ab')"},
		{"from_base64", "from_base64('YWI=')"},
		{"aes_encrypt", "aes_encrypt('hi', '0123456789abcdef')"},
		{"aes_decrypt", "aes_decrypt(aes_encrypt('hi', '0123456789abcdef'), '0123456789abcdef')"},
		{"random_bytes", "length(random_bytes(8))"},
		// regex
		{"regexp_like", "regexp_like(name, 'Ann')"},
		{"regexp_replace", "regexp_replace('a1b2', '[0-9]', 'X')"},
		{"regexp_substr", "regexp_substr('a12b', '[0-9]+')"},
		{"regexp_instr", "regexp_instr('ab12', '[0-9]')"},
		// cast/convert (opcodes, not in builtins map but required)
		{"cast", "cast(id, 'char')"},
		{"convert", "convert('12', signed)"},
	}

	registered := map[string]struct{}{}
	for name := range builtins {
		registered[name] = struct{}{}
	}
	// cast/convert are opcodes
	registered["cast"] = struct{}{}
	registered["convert"] = struct{}{}

	tested := map[string]struct{}{}
	var results []caseResult
	var exprs []string
	var aliases []string
	for _, c := range cases {
		tested[c.name] = struct{}{}
		alias := "f_" + strings.ReplaceAll(c.name, ".", "_")
		exprs = append(exprs, c.expr+" AS "+alias)
		aliases = append(aliases, alias)
	}

	// Batch compile/run in chunks to avoid huge SELECT
	const chunk = 25
	for i := 0; i < len(exprs); i += chunk {
		end := i + chunk
		if end > len(exprs) {
			end = len(exprs)
		}
		sql := "SELECT " + strings.Join(exprs[i:end], ", ")
		p, err := eng.Compile(sql)
		if err != nil {
			for _, a := range aliases[i:end] {
				results = append(results, caseResult{
					Name: a, Category: "builtin", SQL: sql, OK: false, Detail: err.Error(),
				})
			}
			t.Errorf("compile chunk %d: %v\nsql=%s", i/chunk, err, sql)
			continue
		}
		eng.SetPlan(p)
		out, err := eng.Run([]byte(in))
		if err != nil {
			for _, a := range aliases[i:end] {
				results = append(results, caseResult{
					Name: a, Category: "builtin", SQL: sql, OK: false, Detail: err.Error(),
				})
			}
			t.Errorf("run chunk %d: %v", i/chunk, err)
			continue
		}
		var rows []map[string]any
		if err := json.Unmarshal(out, &rows); err != nil || len(rows) != 1 {
			t.Errorf("bad out chunk %d: %s err=%v", i/chunk, out, err)
			continue
		}
		for j := i; j < end; j++ {
			a := aliases[j]
			fn := cases[j].name
			v, ok := rows[0][a]
			detail := fmt.Sprintf("%v", v)
			pass := ok
			results = append(results, caseResult{
				Name: fn, Category: "builtin", SQL: cases[j].expr, OK: pass, Detail: detail,
			})
			if !pass {
				t.Errorf("missing result for %s", fn)
			}
		}
	}

	var missing []string
	for name := range registered {
		if _, ok := tested[name]; !ok {
			missing = append(missing, name)
		}
	}
	sort.Strings(missing)
	if len(missing) > 0 {
		t.Errorf("builtins not covered by test cases (%d): %v", len(missing), missing)
	}

	t.Logf("builtin coverage: tested=%d registered≈%d missing=%d", len(tested), len(registered), len(missing))
	_ = results
}

func TestComplexCDCTransforms(t *testing.T) {
	eng := New()
	eng.Freeze()
	eng.SetClock(func() time.Time {
		return time.Date(2024, 6, 15, 12, 0, 0, 0, time.UTC)
	})
	eng.SetLocation(time.UTC)

	in := `[
	  {"op":"c","ts_ms":1718452245000,"source":{"db":"shop","table":"orders"},"after":{"id":1,"user":"alice","amt":19.9,"status":"NEW","tags":["vip"],"ext":{"city":"SH"}},"before":null},
	  {"op":"u","ts_ms":1718452300000,"source":{"db":"shop","table":"orders"},"after":{"id":1,"user":"alice","amt":29.9,"status":"PAID","tags":["vip","gold"],"ext":{"city":"BJ"}},"before":{"id":1,"user":"alice","amt":19.9,"status":"NEW","tags":["vip"],"ext":{"city":"SH"}}},
	  {"op":"d","ts_ms":1718452400000,"source":{"db":"shop","table":"orders"},"after":null,"before":{"id":2,"user":"bob","amt":5,"status":"NEW","tags":[],"ext":{"city":"HZ"}}},
	  {"op":"r","ts_ms":1718452000000,"source":{"db":"shop","table":"orders"},"after":{"id":9,"user":"skip","amt":1,"status":"NEW","tags":[],"ext":{}},"before":null}
	]`

	sql := `
SELECT
  coalesce(after.id, before.id) AS id,
  coalesce(after.user, before.user) AS user_name,
  upper(coalesce(after.status, before.status)) AS status,
  cast(coalesce(after.amt, before.amt) AS decimal) AS amount,
  ifnull(json_extract(coalesce(after.ext, before.ext), '$.city'), '') AS city,
  coalesce(after.tags, before.tags) AS tags,
  if(op='d', 'DELETE', if(op='c', 'INSERT', 'UPDATE')) AS dml,
  sprintf('%v:%v:%v', source.db, source.table, coalesce(after.id, before.id)) AS route_key,
  date_format(from_unixtime(ts_ms/1000), '%Y-%m-%d %H:%i:%s') AS event_time,
  md5(concat(coalesce(after.user, before.user), '-', cast(coalesce(after.id, before.id) AS char))) AS user_hash,
  case op when 'c' then 1 when 'u' then 2 when 'd' then 3 else 0 end AS op_ord,
  json_length(coalesce(after.tags, json_array())) AS tag_cnt
WHERE op IN ('c','u','d') AND coalesce(after.id, before.id) IS NOT NULL
`
	p, err := eng.Compile(sql)
	if err != nil {
		t.Fatalf("compile: %v", err)
	}
	eng.SetPlan(p)
	out, err := eng.Run([]byte(in))
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	var rows []map[string]any
	if err := json.Unmarshal(out, &rows); err != nil {
		t.Fatalf("json: %v out=%s", err, out)
	}
	if len(rows) != 3 {
		t.Fatalf("want 3 rows (r filtered), got %d: %s", len(rows), out)
	}
	// row order preserved
	if int(rows[0]["id"].(float64)) != 1 || rows[0]["dml"] != "INSERT" {
		t.Fatalf("row0=%v", rows[0])
	}
	if rows[1]["dml"] != "UPDATE" || rows[1]["city"] != "BJ" {
		t.Fatalf("row1=%v", rows[1])
	}
	if rows[2]["dml"] != "DELETE" || rows[2]["user_name"] != "bob" {
		t.Fatalf("row2=%v", rows[2])
	}
	t.Logf("cdc complex out: %s", out)
}

func TestComplexNestedProjection(t *testing.T) {
	sql := `
SELECT
  payload.user.name AS name,
  payload.user.age AS age,
  tags[0] AS first_tag,
  payload->'$.user.name' AS arrow_name,
  payload->>'$.user.name' AS arrow_unquote,
  sprintf('%v<%v>', lower(payload.user.name), payload.user.age) AS label,
  if(payload.user.age >= 18 AND tags[0] = 'red', 'ok', 'no') AS gate,
  json_set(payload, '$.user.age', payload.user.age + 1) AS aged,
  cast(score AS char) AS score_s,
  score * 2 + 1 AS score2,
  name LIKE '%nn%' OR name REGEXP 'A' AS hit
WHERE payload.user.age BETWEEN 18 AND 40 AND id IN (1,7,9)
`
	in := `[
	  {"id":7,"name":"Ann","score":3,"tags":["red","blue"],"payload":{"user":{"name":"Ann","age":20}}},
	  {"id":8,"name":"Bob","score":1,"tags":["x"],"payload":{"user":{"name":"Bob","age":17}}},
	  {"id":9,"name":"Cy","score":2,"tags":["red"],"payload":{"user":{"name":"Cy","age":30}}}
	]`
	out := mustCompileRun(t, sql, in, nil)
	var rows []map[string]any
	if err := json.Unmarshal([]byte(out), &rows); err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 {
		t.Fatalf("want 2 rows, got %d %s", len(rows), out)
	}
}

func TestGenerateFunctionTestReport(t *testing.T) {
	eng := New()
	eng.Freeze()
	eng.SetClock(func() time.Time {
		return time.Date(2024, 6, 15, 12, 30, 45, 0, time.UTC)
	})
	eng.SetLocation(time.UTC)
	eng.AllowNondeterministic(true)

	type item struct {
		cat, name, expr string
	}
	var items []item
	add := func(cat, name, expr string) { items = append(items, item{cat, name, expr}) }

	// Rebuild compact coverage list from builtins map + cast/convert
	names := make([]string, 0, len(builtins)+2)
	for n := range builtins {
		names = append(names, n)
	}
	names = append(names, "cast", "convert")
	sort.Strings(names)

	// expression templates for report (must succeed on sample row)
	exprOf := map[string]string{
		"ifnull": "ifnull(null, 1)", "coalesce": "coalesce(null, 1)", "if": "if(1,'y','n')",
		"nullif": "nullif(1,0)", "isnull": "isnull(null)", "greatest": "greatest(1,2)", "least": "least(1,2)",
		"concat": "concat('a','b')", "concat_ws": "concat_ws('-',1,2)", "sprintf": "sprintf('%v',1)",
		"upper": "upper('a')", "ucase": "ucase('a')", "lower": "lower('A')", "lcase": "lcase('A')",
		"length": "length('ab')", "octet_length": "octet_length('ab')", "char_length": "char_length('ab')",
		"character_length": "character_length('ab')", "trim": "trim(' a ')", "ltrim": "ltrim(' a')", "rtrim": "rtrim('a ')",
		"replace": "replace('a','a','b')", "left": "left('abc',2)", "right": "right('abc',2)",
		"substring": "substring('abc',1,2)", "substr": "substr('abc',1,2)", "mid": "mid('abc',1,2)",
		"insert": "insert('abc',2,1,'X')", "repeat": "repeat('a',2)", "reverse": "reverse('ab')",
		"instr": "instr('abc','b')", "locate": "locate('b','abc')", "position": "position('b','abc')",
		"find_in_set": "find_in_set('b','a,b')", "field": "field('b','a','b')", "lpad": "lpad('a',2,'0')",
		"rpad": "rpad('a',2,'0')", "space": "space(2)", "elt": "elt(1,'a')", "make_set": "make_set(1,'a')",
		"substring_index": "substring_index('a.b','.',1)", "format": "format(1.2,1)", "quote": "quote('a')",
		"ascii": "ascii('A')", "ord": "ord('A')", "char": "char(65)", "hex": "hex('A')", "unhex": "unhex('41')",
		"bin": "bin(2)", "oct": "oct(8)", "soundex": "soundex('a')",
		"abs": "abs(-1)", "ceil": "ceil(1.1)", "ceiling": "ceiling(1.1)", "floor": "floor(1.9)",
		"round": "round(1.4)", "truncate": "truncate(1.29,1)", "mod": "mod(5,2)", "pow": "pow(2,2)", "power": "power(2,2)",
		"sqrt": "sqrt(4)", "exp": "exp(0)", "ln": "ln(1)", "log": "log(10)", "log10": "log10(10)", "log2": "log2(2)",
		"sign": "sign(1)", "sin": "sin(0)", "cos": "cos(0)", "tan": "tan(0)", "asin": "asin(0)", "acos": "acos(1)",
		"atan": "atan(0)", "atan2": "atan2(0,1)", "cot": "cot(1)", "radians": "radians(180)", "degrees": "degrees(1)",
		"pi": "pi()", "conv": "conv('10',10,2)", "crc32": "crc32('a')", "rand": "rand(1)", "bit_count": "bit_count(1)",
		"json_extract": "json_extract(json_object('a',1),'$.a')", "json_unquote": "json_unquote(json_quote('x'))",
		"json_type": "json_type(1)", "json_array": "json_array(1)", "json_object": "json_object('a',1)",
		"json_quote": "json_quote('x')", "json_keys": "json_keys(json_object('a',1))", "json_length": "json_length(json_array(1))",
		"json_depth": "json_depth(json_array(1))", "json_contains": "json_contains(json_array(1), json_array(1))",
		"json_contains_path": "json_contains_path(json_object('a',1),'one','$.a')",
		"json_overlaps": "json_overlaps(json_array(1), json_array(1))", "member_of": "member_of(1, json_array(1))",
		"json_set": "json_set(json_object('a',1),'$.b',2)", "json_insert": "json_insert(json_object('a',1),'$.b',2)",
		"json_replace": "json_replace(json_object('a',1),'$.a',2)", "json_remove": "json_remove(json_object('a',1),'$.a')",
		"json_array_append": "json_array_append(json_array(1),'$',2)", "json_array_insert": "json_array_insert(json_array(1),'$[0]',0)",
		"json_merge_patch": "json_merge_patch(json_object('a',1), json_object('b',2))",
		"json_merge_preserve": "json_merge_preserve(json_array(1), json_array(2))",
		"json_merge": "json_merge(json_array(1), json_array(2))", "json_valid": "json_valid('1')",
		"json_pretty": "json_pretty(json_array(1))", "json_search": "json_search(json_array('a'),'one','a')",
		"json_value": "json_value(json_object('a','x'),'$.a')",
		"json_schema_valid": "json_schema_valid(json_object('a',1), json_object('a',1))",
		"json_schema_validation_report": "json_schema_validation_report(json_object('a',1), json_object('a',1))",
		"now": "now()", "current_timestamp": "current_timestamp()", "localtime": "localtime()",
		"localtimestamp": "localtimestamp()", "sysdate": "sysdate()", "curdate": "curdate()",
		"current_date": "current_date()", "curtime": "curtime()", "current_time": "current_time()",
		"utc_date": "utc_date()", "utc_time": "utc_time()", "utc_timestamp": "utc_timestamp()",
		"unix_timestamp": "unix_timestamp('2024-06-15 12:30:45')", "from_unixtime": "from_unixtime(1718452245)",
		"date": "date('2024-06-15 12:30:45')", "time": "time('2024-06-15 12:30:45')",
		"timestamp": "timestamp('2024-06-15 12:30:45')", "makedate": "makedate(2024,1)", "maketime": "maketime(1,2,3)",
		"str_to_date": "str_to_date('2024-06-15','%Y-%m-%d')", "from_days": "from_days(1000)",
		"to_days": "to_days('2024-06-15')", "to_seconds": "to_seconds('2024-06-15')",
		"sec_to_time": "sec_to_time(61)", "time_to_sec": "time_to_sec('00:01:01')",
		"date_add": "date_add('2024-06-15',1,'DAY')", "adddate": "adddate('2024-06-15',1)",
		"date_sub": "date_sub('2024-06-15',1,'DAY')", "subdate": "subdate('2024-06-15',1)",
		"addtime": "addtime('2024-06-15 00:00:00','01:00:00')", "subtime": "subtime('2024-06-15 02:00:00','01:00:00')",
		"timestampadd": "timestampadd('DAY',1,'2024-06-15')", "timestampdiff": "timestampdiff('DAY','2024-06-01','2024-06-15')",
		"datediff": "datediff('2024-06-15','2024-06-01')", "timediff": "timediff('12:00:00','11:00:00')",
		"year": "year('2024-06-15')", "month": "month('2024-06-15')", "day": "day('2024-06-15')",
		"dayofmonth": "dayofmonth('2024-06-15')", "dayofweek": "dayofweek('2024-06-15')", "dayofyear": "dayofyear('2024-06-15')",
		"week": "week('2024-06-15')", "weekday": "weekday('2024-06-15')", "weekofyear": "weekofyear('2024-06-15')",
		"quarter": "quarter('2024-06-15')", "hour": "hour('2024-06-15 12:30:45')", "minute": "minute('2024-06-15 12:30:45')",
		"second": "second('2024-06-15 12:30:45')", "microsecond": "microsecond('2024-06-15 12:30:45')",
		"last_day": "last_day('2024-06-15')", "extract": "extract('YEAR','2024-06-15')",
		"date_format": "date_format('2024-06-15','%Y-%m')", "time_format": "time_format('12:30:45','%H:%i')",
		"get_format": "get_format('DATE','ISO')", "convert_tz": "convert_tz('2024-06-15 12:00:00','UTC','UTC')",
		"monthname": "monthname('2024-06-15')", "dayname": "dayname('2024-06-15')",
		"md5": "md5('a')", "sha1": "sha1('a')", "sha": "sha('a')", "sha2": "sha2('a',256)",
		"to_base64": "to_base64('a')", "from_base64": "from_base64('YQ==')",
		"aes_encrypt": "length(aes_encrypt('hi','0123456789abcdef'))",
		"aes_decrypt": "aes_decrypt(aes_encrypt('hi','0123456789abcdef'),'0123456789abcdef')",
		"random_bytes": "length(random_bytes(4))",
		"regexp_like": "regexp_like('abc','b')", "regexp_replace": "regexp_replace('a1','[0-9]','X')",
		"regexp_substr": "regexp_substr('a12','[0-9]+')", "regexp_instr": "regexp_instr('a1','[0-9]')",
		"cast": "cast(1 AS char)", "convert": "convert('1', signed)",
	}

	catOf := func(n string) string {
		switch {
		case strings.HasPrefix(n, "json_") || n == "member_of":
			return "json"
		case n == "md5" || n == "sha" || n == "sha1" || n == "sha2" || strings.Contains(n, "base64") || strings.HasPrefix(n, "aes_") || n == "random_bytes":
			return "crypto"
		case strings.HasPrefix(n, "regexp"):
			return "regex"
		case n == "cast" || n == "convert":
			return "type"
		case n == "if" || n == "ifnull" || n == "nullif" || n == "isnull" || n == "coalesce" || n == "greatest" || n == "least":
			return "flow"
		case n == "abs" || n == "ceil" || n == "ceiling" || n == "floor" || n == "round" || n == "truncate" || n == "mod" ||
			n == "pow" || n == "power" || n == "sqrt" || n == "exp" || n == "ln" || n == "log" || n == "log10" || n == "log2" ||
			n == "sign" || n == "sin" || n == "cos" || n == "tan" || n == "asin" || n == "acos" || n == "atan" || n == "atan2" ||
			n == "cot" || n == "radians" || n == "degrees" || n == "pi" || n == "conv" || n == "crc32" || n == "rand" || n == "bit_count":
			return "numeric"
		case n == "now" || n == "sysdate" || strings.Contains(n, "date") || strings.Contains(n, "time") ||
			n == "year" || n == "month" || n == "day" || n == "hour" || n == "minute" || n == "second" ||
			n == "microsecond" || n == "quarter" || n == "week" || n == "weekday" || n == "weekofyear" ||
			n == "dayofweek" || n == "dayofmonth" || n == "dayofyear" || n == "extract" || n == "last_day" ||
			n == "monthname" || n == "dayname" || n == "makedate" || n == "maketime" || n == "convert_tz" ||
			n == "curdate" || n == "curtime" || n == "current_date" || n == "current_time" || n == "current_timestamp" ||
			n == "localtime" || n == "localtimestamp" || n == "utc_date" || n == "utc_time" || n == "utc_timestamp" ||
			n == "from_days" || n == "to_days" || n == "to_seconds" || n == "from_unixtime" || n == "unix_timestamp" ||
			n == "sec_to_time" || n == "time_to_sec" || n == "adddate" || n == "subdate" || n == "addtime" || n == "subtime" ||
			n == "timestampadd" || n == "timestampdiff" || n == "datediff" || n == "timediff" || n == "get_format":
			return "datetime"
		default:
			return "string"
		}
	}

	var results []caseResult
	pass, fail := 0, 0
	for _, n := range names {
		expr, ok := exprOf[n]
		if !ok {
			results = append(results, caseResult{Name: n, Category: catOf(n), OK: false, Detail: "no test expression"})
			fail++
			continue
		}
		add(catOf(n), n, expr)
		sql := "SELECT " + expr + " AS v"
		p, err := eng.Compile(sql)
		if err != nil {
			results = append(results, caseResult{Name: n, Category: catOf(n), SQL: expr, OK: false, Detail: "compile: " + err.Error()})
			fail++
			continue
		}
		eng.SetPlan(p)
		out, err := eng.Run([]byte(`[{}]`))
		if err != nil {
			results = append(results, caseResult{Name: n, Category: catOf(n), SQL: expr, OK: false, Detail: "run: " + err.Error()})
			fail++
			continue
		}
		var rows []map[string]any
		if err := json.Unmarshal(out, &rows); err != nil || len(rows) != 1 {
			results = append(results, caseResult{Name: n, Category: catOf(n), SQL: expr, OK: false, Detail: "bad json: " + string(out)})
			fail++
			continue
		}
		results = append(results, caseResult{Name: n, Category: catOf(n), SQL: expr, OK: true, Detail: fmt.Sprintf("%v", rows[0]["v"])})
		pass++
	}

	// complex scenarios section
	type complexCase struct {
		name string
		fn   func() error
	}
	complexOK := 0
	complexFail := 0
	complexes := []complexCase{
		{"cdc_upsert_delete_mapping", func() error {
			TestComplexCDCTransforms(t)
			if t.Failed() {
				return fmt.Errorf("failed")
			}
			return nil
		}},
		{"nested_path_arrow_sprintf", func() error {
			TestComplexNestedProjection(t)
			if t.Failed() {
				return fmt.Errorf("failed")
			}
			return nil
		}},
	}
	// Don't nest FailNow tests — run inline instead
	complexResults := []caseResult{}
	{
		sql := `SELECT coalesce(after.id, before.id) AS id, sprintf('%v/%v', op, coalesce(after.id, before.id)) AS rk
WHERE op IN ('c','u','d')`
		in := `[{"op":"c","after":{"id":1},"before":null},{"op":"d","after":null,"before":{"id":2}}]`
		p, err := eng.Compile(sql)
		if err != nil {
			complexResults = append(complexResults, caseResult{Name: "cdc_route", Category: "complex", OK: false, Detail: err.Error()})
			complexFail++
		} else {
			eng.SetPlan(p)
			out, err := eng.Run([]byte(in))
			ok := err == nil && strings.Contains(string(out), `"id":1`) && strings.Contains(string(out), `"id":2`)
			complexResults = append(complexResults, caseResult{Name: "cdc_route", Category: "complex", SQL: sql, OK: ok, Detail: string(out)})
			if ok {
				complexOK++
			} else {
				complexFail++
			}
		}
	}
	{
		sql := `SELECT payload.user.name AS n, tags[0] AS t, payload->>'$.user.age' AS age,
sprintf('%v-%v', upper(payload.user.name), tags[0]) AS label
WHERE payload.user.age >= 18 AND 1 MEMBER OF (json_array(1,2))`
		in := `[{"payload":{"user":{"name":"ann","age":20}},"tags":["red"]}]`
		p, err := eng.Compile(sql)
		if err != nil {
			complexResults = append(complexResults, caseResult{Name: "nested_json_path", Category: "complex", OK: false, Detail: err.Error()})
			complexFail++
		} else {
			eng.SetPlan(p)
			out, err := eng.Run([]byte(in))
			ok := err == nil && strings.Contains(string(out), "ANN-red")
			complexResults = append(complexResults, caseResult{Name: "nested_json_path", Category: "complex", SQL: sql, OK: ok, Detail: string(out)})
			if ok {
				complexOK++
			} else {
				complexFail++
			}
		}
	}
	{
		sql := `SELECT
  date_format(ts, '%Y%m%d') AS dt,
  md5(concat(user, '-', cast(amt AS char))) AS dig,
  json_set(ext, '$.flag', if(amt>10,'H','L')) AS ext2,
  aes_decrypt(aes_encrypt(user, '0123456789abcdef'), '0123456789abcdef') AS user2
WHERE regexp_like(user, '^[a-z]+$')`
		in := `[{"ts":"2024-06-15 10:00:00","user":"alice","amt":12.5,"ext":{"city":"SH"}}]`
		p, err := eng.Compile(sql)
		if err != nil {
			complexResults = append(complexResults, caseResult{Name: "datetime_crypto_json", Category: "complex", OK: false, Detail: err.Error()})
			complexFail++
		} else {
			eng.SetPlan(p)
			out, err := eng.Run([]byte(in))
			ok := err == nil && strings.Contains(string(out), `"dt":"20240615"`) && strings.Contains(string(out), `"user2":"alice"`)
			complexResults = append(complexResults, caseResult{Name: "datetime_crypto_json", Category: "complex", SQL: sql, OK: ok, Detail: string(out)})
			if ok {
				complexOK++
			} else {
				complexFail++
			}
		}
	}
	_ = complexes

	dir := filepath.Join("testdata")
	_ = os.MkdirAll(dir, 0o755)
	reportPath := filepath.Join(dir, "function_test_report.md")

	var b strings.Builder
	b.WriteString("# jsonsql 函数与转换测试报告\n\n")
	b.WriteString(fmt.Sprintf("- 生成时间: %s\n", time.Now().Format("2006-01-02 15:04:05")))
	b.WriteString(fmt.Sprintf("- 内置函数用例: **%d** 通过 / **%d** 失败 / 合计 **%d**\n", pass, fail, pass+fail))
	b.WriteString(fmt.Sprintf("- 复杂转换用例: **%d** 通过 / **%d** 失败 / 合计 **%d**\n\n", complexOK, complexFail, complexOK+complexFail))

	b.WriteString("## 复杂转换用例\n\n")
	b.WriteString("| 用例 | 结果 | 说明 |\n|---|---|---|\n")
	for _, r := range complexResults {
		status := "PASS"
		if !r.OK {
			status = "FAIL"
		}
		detail := strings.ReplaceAll(r.Detail, "|", "\\|")
		if len(detail) > 120 {
			detail = detail[:120] + "..."
		}
		b.WriteString(fmt.Sprintf("| %s | %s | `%s` |\n", r.Name, status, detail))
	}

	b.WriteString("\n## 全函数覆盖\n\n")
	byCat := map[string][]caseResult{}
	var cats []string
	for _, r := range results {
		if _, ok := byCat[r.Category]; !ok {
			cats = append(cats, r.Category)
		}
		byCat[r.Category] = append(byCat[r.Category], r)
	}
	sort.Strings(cats)
	for _, cat := range cats {
		list := byCat[cat]
		cp, cf := 0, 0
		for _, r := range list {
			if r.OK {
				cp++
			} else {
				cf++
			}
		}
		b.WriteString(fmt.Sprintf("### %s (%d/%d)\n\n", cat, cp, cp+cf))
		b.WriteString("| 函数 | 结果 | 表达式 | 输出摘要 |\n|---|---|---|---|\n")
		for _, r := range list {
			status := "PASS"
			if !r.OK {
				status = "FAIL"
			}
			detail := strings.ReplaceAll(fmt.Sprintf("%v", r.Detail), "|", "\\|")
			detail = strings.ReplaceAll(detail, "\n", " ")
			if len(detail) > 80 {
				detail = detail[:80] + "..."
			}
			b.WriteString(fmt.Sprintf("| `%s` | %s | `%s` | %s |\n", r.Name, status, r.SQL, detail))
		}
		b.WriteString("\n")
	}

	if err := os.WriteFile(reportPath, []byte(b.String()), 0o644); err != nil {
		t.Fatalf("write report: %v", err)
	}
	t.Logf("report written: %s (funcs %d/%d, complex %d/%d)", reportPath, pass, pass+fail, complexOK, complexOK+complexFail)
	if fail > 0 || complexFail > 0 {
		t.Errorf("failures: funcs=%d complex=%d; see %s", fail, complexFail, reportPath)
	}
}
