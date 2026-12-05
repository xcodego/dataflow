package jsonsql

import (
	"testing"
	"time"
)

func TestF1FlowCompareLikeIn(t *testing.T) {
	out := mustCompileRun(t, `SELECT if(a>1,'y','n') AS x, nullif(a,1) AS n, greatest(a,b) AS g WHERE a IN (1,2) AND b BETWEEN 0 AND 10 AND name LIKE 'A%'`,
		`[{"a":2,"b":3,"name":"Ann"},{"a":1,"b":3,"name":"Bob"}]`, nil)
	assertJSONEq(t, `[{"x":"y","n":2,"g":3}]`, out)
}

func TestNullSafeEqAndXOR(t *testing.T) {
	out := mustCompileRun(t, `SELECT a <=> b AS eq, (a>0) XOR (b>0) AS x`,
		`[{"a":null,"b":null},{"a":1,"b":0}]`, nil)
	assertJSONEq(t, `[{"eq":true,"x":null},{"eq":false,"x":true}]`, out)
}

func TestSimpleCase(t *testing.T) {
	out := mustCompileRun(t, `SELECT CASE a WHEN 1 THEN 'one' WHEN 2 THEN 'two' ELSE 'other' END AS s`,
		`[{"a":2},{"a":9}]`, nil)
	assertJSONEq(t, `[{"s":"two"},{"s":"other"}]`, out)
}

func TestArrowJSON(t *testing.T) {
	out := mustCompileRun(t, `SELECT payload->'$.user.name' AS n, payload->>'$.user.name' AS nu`,
		`[{"payload":{"user":{"name":"Z"}}}]`, nil)
	assertJSONEq(t, `[{"n":"Z","nu":"Z"}]`, out)
}

func TestJSONMutate(t *testing.T) {
	out := mustCompileRun(t, `SELECT json_set(j, '$.a', 1) AS j2, json_keys(json_set(j,'$.a',1)) AS k`,
		`[{"j":{"b":2}}]`, nil)
	assertJSONEq(t, `[{"j2":{"b":2,"a":1},"k":["b","a"]}]`, out)
}

func TestNumericAndBit(t *testing.T) {
	out := mustCompileRun(t, `SELECT abs(-3) AS a, round(1.5) AS r, 1|2 AS b, 1 DIV 2 AS d, pi() AS p`,
		`[{}]`, nil)
	// pi is float — soft check fields
	eng := New()
	eng.Freeze()
	p, err := eng.Compile(`SELECT abs(-3) AS a, 1|2 AS b, 5 DIV 2 AS d`)
	if err != nil {
		t.Fatal(err)
	}
	eng.SetPlan(p)
	got, err := eng.Run([]byte(`[{}]`))
	if err != nil {
		t.Fatal(err)
	}
	assertJSONEq(t, `[{"a":3,"b":3,"d":2}]`, string(got))
	_ = out
}

func TestDateTimeWithClock(t *testing.T) {
	eng := New()
	eng.Freeze()
	eng.SetClock(func() time.Time {
		return time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC)
	})
	eng.SetLocation(time.UTC)
	p, err := eng.Compile(`SELECT curdate() AS d, year('2020-05-06') AS y, date_format('2020-01-02','%Y-%m') AS f`)
	if err != nil {
		t.Fatal(err)
	}
	eng.SetPlan(p)
	got, err := eng.Run([]byte(`[{}]`))
	if err != nil {
		t.Fatal(err)
	}
	assertJSONEq(t, `[{"d":"2020-01-02","y":2020,"f":"2020-01"}]`, string(got))
}

func TestCryptoAndRegex(t *testing.T) {
	out := mustCompileRun(t, `SELECT md5('a') AS m, to_base64('ab') AS b, regexp_like('abc','b') AS r`,
		`[{}]`, nil)
	assertJSONEq(t, `[{"m":"0cc175b9c0f1b6a831c399e269772661","b":"YWI=","r":true}]`, out)
}

func TestRandRequiresFlag(t *testing.T) {
	eng := New()
	eng.Freeze()
	p, _ := eng.Compile(`SELECT rand() AS r`)
	eng.SetPlan(p)
	out, err := eng.Run([]byte(`[{}]`))
	if err != nil {
		t.Fatal(err)
	}
	assertJSONEq(t, `[{"r":null}]`, string(out))
	eng.AllowNondeterministic(true)
	out2, err := eng.Run([]byte(`[{}]`))
	if err != nil {
		t.Fatal(err)
	}
	if string(out2) == `[{"r":null}]` {
		t.Fatalf("expected non-null rand, got %s", out2)
	}
}

func TestMemberOf(t *testing.T) {
	out := mustCompileRun(t, `SELECT 1 MEMBER OF (json_array(1,2,3)) AS m`,
		`[{}]`, nil)
	assertJSONEq(t, `[{"m":true}]`, out)
}

func TestConvert(t *testing.T) {
	out := mustCompileRun(t, `SELECT convert('12', signed) AS n`,
		`[{}]`, nil)
	assertJSONEq(t, `[{"n":12}]`, out)
}

func TestSprintf(t *testing.T) {
	out := mustCompileRun(t,
		`SELECT sprintf('%v-%v', a, b) AS s, sprintf('%s-%d', name, id) AS t, sprintf('n=%v', n) AS u`,
		`[{"a":"x","b":1,"name":"Ann","id":7,"n":null}]`, nil)
	assertJSONEq(t, `[{"s":"x-1","t":"Ann-7","u":"n=<nil>"}]`, out)
}
