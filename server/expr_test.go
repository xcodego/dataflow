package server

import (
	"reflect"
	"strings"
	"testing"
)

func TestSelectExpr(t *testing.T) {
	c, buf := newTestConn(t)

	tests := []struct {
		name     string
		sql      string
		wantKind byte
		wantCode uint16
		wantCols []string
		wantRows [][]string
	}{
		// 算术与精度
		{"int arith", "SELECT 102960 * 4", 'r', 0, []string{"102960 * 4"}, [][]string{{"411840"}}},
		{"precedence", "SELECT 1 + 2 * 3, (1 + 2) * 3", 'r', 0, nil, [][]string{{"7", "9"}}},
		{"unary", "SELECT -2 * -3, - (1 + 1), +5", 'r', 0, nil, [][]string{{"6", "-2", "5"}}},
		{"div keeps scale", "SELECT 10 / 4, 10 / 5, 1 / 3", 'r', 0, nil, [][]string{{"2.5000", "2.0000", "0.3333"}}},
		{"decimal exact", "SELECT 0.1 + 0.2, 1.50 * 2, 1.5 - 2", 'r', 0, nil, [][]string{{"0.3", "3.00", "-0.5"}}},
		{"int div mod", "SELECT 10 DIV 4, -10 DIV 4, 10 % 4, -10 % 4, 10 MOD 3", 'r', 0, nil,
			[][]string{{"2", "-2", "2", "-2", "1"}}},
		{"div by zero", "SELECT 1 / 0, 1 DIV 0, 5 % 0", 'r', 0, nil, [][]string{{"NULL", "NULL", "NULL"}}},
		{"float literal", "SELECT 1e3 + 1, 1.5e-2 * 2", 'r', 0, []string{"1e3 + 1", "1.5e-2 * 2"}, [][]string{{"1001", "0.03"}}},
		{"string to number", "SELECT '12abc' * 2, 'x' + 1", 'r', 0, nil, [][]string{{"24", "1"}}},
		{"bigint overflow", "SELECT 9223372036854775807 + 1", 0xff, 1690, nil, nil},
		{"double overflow", "SELECT 1e308 * 10", 0xff, 1690, nil, nil},
		{"variable arith", "SELECT @@version_comment LIKE 'SharkFlow%', 1 + 1 AS two", 'r', 0, nil, [][]string{{"1", "2"}}},

		// 比较与逻辑
		{"compare", "SELECT 1 < 2, 2 >= 3, 'a' <> 'b', 1 != 1, 2 <= 2", 'r', 0, nil, [][]string{{"1", "0", "1", "0", "1"}}},
		{"logic", "SELECT 2 * 3 = 6 AND 'a' < 'b', NOT 0, 1 XOR 1, 0 OR 0", 'r', 0, nil, [][]string{{"1", "1", "0", "0"}}},
		{"null logic", "SELECT NULL AND 0, NULL OR 1, NULL OR 0", 'r', 0, nil, [][]string{{"0", "1", "NULL"}}},
		{"null compare", "SELECT NULL = NULL, NULL <=> NULL, NULL <=> 1, NULL + 1", 'r', 0, nil,
			[][]string{{"NULL", "1", "0", "NULL"}}},
		{"is", "SELECT NULL IS NULL, 1 IS NOT NULL, 0 IS FALSE, NULL IS NOT TRUE", 'r', 0, nil, [][]string{{"1", "1", "1", "1"}}},
		{"between", "SELECT 2 BETWEEN 1 AND 3, 5 NOT BETWEEN 1 AND 3", 'r', 0, nil, [][]string{{"1", "1"}}},
		{"in", "SELECT 2 IN (1, 2, 3), 4 IN (1, 2, NULL), 4 NOT IN (1, 2)", 'r', 0, nil, [][]string{{"1", "NULL", "1"}}},
		{"like", "SELECT 'abc' LIKE 'a%', 'abc' LIKE 'a_', 'abc' NOT LIKE 'a_'", 'r', 0, nil,
			[][]string{{"1", "0", "1"}}},
		// SQL 字符串里的 \\ 是 \，LIKE 中 \ 转义 %，所以模式匹配字面的 "a%c"
		{"like escape", "SELECT 'abc' LIKE 'a\\\\%c', 'a%c' LIKE 'a\\\\%c'", 'r', 0, nil, [][]string{{"0", "1"}}},
		{"case searched", "SELECT CASE WHEN 1 > 2 THEN 'a' WHEN 2 > 1 THEN 'b' ELSE 'c' END AS r", 'r', 0, []string{"r"}, [][]string{{"b"}}},
		{"case operand", "SELECT CASE 3 WHEN 1 THEN 'x' WHEN 3 THEN 'y' END, CASE NULL WHEN NULL THEN 1 END", 'r', 0, nil,
			[][]string{{"y", "NULL"}}},

		// 数学函数
		{"abs", "SELECT ABS(-5), ABS(-5.5), ABS(3)", 'r', 0, nil, [][]string{{"5", "5.5", "3"}}},
		{"ceil floor", "SELECT CEIL(1.2), CEILING(-1.2), FLOOR(-1.2), FLOOR(2)", 'r', 0, nil, [][]string{{"2", "-1", "-2", "2"}}},
		{"round", "SELECT ROUND(2.5), ROUND(-2.5), ROUND(1.567, 2), ROUND(1234, -2)", 'r', 0, nil,
			[][]string{{"3", "-3", "1.57", "1200"}}},
		{"truncate", "SELECT TRUNCATE(1.999, 2), TRUNCATE(-1.999, 1)", 'r', 0, nil, [][]string{{"1.99", "-1.9"}}},
		{"mod power", "SELECT MOD(10, 4), POW(2, 10), POWER(2, 0.5), SQRT(16)", 'r', 0, nil,
			[][]string{{"2", "1024", "1.4142135623730951", "4"}}},
		{"sqrt negative", "SELECT SQRT(-1)", 'r', 0, nil, [][]string{{"NULL"}}},
		{"logs", "SELECT LN(1), LOG10(1000), LOG2(8), LOG(10, 100), LOG(0)", 'r', 0, nil,
			[][]string{{"0", "3", "3", "2", "NULL"}}},
		{"pi sign", "SELECT PI(), SIGN(-3), SIGN(0), SIGN(2.5)", 'r', 0, nil, [][]string{{"3.141593", "-1", "0", "1"}}},
		{"greatest least", "SELECT GREATEST(1, 5, 3), LEAST(1, 5, 3), GREATEST(1, NULL)", 'r', 0, nil,
			[][]string{{"5", "1", "NULL"}}},
		{"trig", "SELECT DEGREES(0), RADIANS(0), ATAN(0, 1), ASIN(2)", 'r', 0, nil, [][]string{{"0", "0", "0", "NULL"}}},
		{"rand range", "SELECT RAND() < 1, RAND(1) < 1", 'r', 0, nil, [][]string{{"1", "1"}}},

		// 字符串函数
		{"concat", "SELECT CONCAT('a', 1, 2.5), CONCAT('a', NULL), CONCAT_WS('-', 'a', NULL, 'b')", 'r', 0, nil,
			[][]string{{"a12.5", "NULL", "a-b"}}},
		{"length", "SELECT LENGTH('abc'), CHAR_LENGTH('中文'), LENGTH('中文')", 'r', 0, nil, [][]string{{"3", "2", "6"}}},
		{"case", "SELECT UPPER('abc'), LOWER('ABC'), UCASE('x'), LCASE('Y')", 'r', 0, nil, [][]string{{"ABC", "abc", "X", "y"}}},
		{"substring", "SELECT SUBSTRING('abcdef', 2, 3), SUBSTRING('abcdef', -2), SUBSTR('abc', 0), MID('abc', 5)", 'r', 0, nil,
			[][]string{{"bcd", "ef", "", ""}}},
		{"left right", "SELECT LEFT('abc', 2), RIGHT('abc', 2), LEFT('abc', 10)", 'r', 0, nil, [][]string{{"ab", "bc", "abc"}}},
		{"trim", "SELECT TRIM('  a  '), LTRIM(' a '), RTRIM(' a ')", 'r', 0, nil, [][]string{{"a", "a ", " a"}}},
		{"replace repeat reverse", "SELECT REPLACE('aaa', 'a', 'b'), REPEAT('ab', 3), REVERSE('abc')", 'r', 0, nil,
			[][]string{{"bbb", "ababab", "cba"}}},
		{"pad", "SELECT LPAD('hi', 5, '*'), RPAD('hi', 5, 'ab'), LPAD('hello', 2, 'x')", 'r', 0, nil,
			[][]string{{"***hi", "hiaba", "he"}}},
		{"pad empty", "SELECT RPAD('hi', 5, '')", 'r', 0, nil, [][]string{{"NULL"}}},
		{"instr locate", "SELECT INSTR('abc', 'c'), LOCATE('b', 'abc'), LOCATE('z', 'abc')", 'r', 0, nil, [][]string{{"3", "2", "0"}}},

		// 控制流与时间
		{"if ifnull", "SELECT IF(1 > 0, 'y', 'n'), IFNULL(NULL, 'd'), NULLIF(1, 1), COALESCE(NULL, NULL, 3), ISNULL(NULL)", 'r', 0, nil,
			[][]string{{"y", "d", "NULL", "3", "1"}}},
		{"time", "SELECT LENGTH(CURDATE()), LENGTH(NOW()), LENGTH(NOW(3)), LENGTH(CURRENT_TIME), UNIX_TIMESTAMP() > 0", 'r', 0, nil,
			[][]string{{"10", "19", "23", "8", "1"}}},
		{"date_format", "SELECT DATE_FORMAT('2024-05-06 07:08:09', '%Y-%m-%d') AS d, CONCAT('a', '-', 'b') AS c LIMIT 1", 'r', 0,
			[]string{"d", "c"}, [][]string{{"2024-05-06", "a-b"}}},
		{"date_format time", "SELECT DATE_FORMAT('2024-05-06 07:08:09', '%H:%i:%s'), DATE_FORMAT('bad', '%Y')", 'r', 0, nil,
			[][]string{{"07:08:09", "NULL"}}},

		// CAST
		{"cast datetime decimal char", "SELECT CAST('2024-12-31 23:59:59' AS DATETIME) AS dt, CAST(123.456 AS DECIMAL(10,3)) AS d, CAST(NULL AS CHAR) AS n LIMIT 1", 'r', 0,
			[]string{"dt", "d", "n"}, [][]string{{"2024-12-31 23:59:59", "123.456", "NULL"}}},
		{"cast signed decimal", "SELECT CAST(1 AS SIGNED) AS i, CAST(1.5 AS DECIMAL(4,1)) AS d LIMIT 1", 'r', 0,
			[]string{"i", "d"}, [][]string{{"1", "1.5"}}},
		{"cast json as char", "SELECT CAST(JSON_OBJECT('a', 1, 'b', 'x') AS CHAR) AS j LIMIT 1", 'r', 0,
			[]string{"j"}, [][]string{{`{"a": 1, "b": "x"}`}}},
		{"cast date", "SELECT CAST('2024-12-31' AS DATE)", 'r', 0, nil, [][]string{{"2024-12-31"}}},
		{"cast bad datetime", "SELECT CAST('not-a-date' AS DATETIME)", 'r', 0, nil, [][]string{{"NULL"}}},

		// 列名与别名
		{"alias", "SELECT 1 + 1 two, 2 * 3 AS six", 'r', 0, []string{"two", "six"}, [][]string{{"2", "6"}}},
		{"string column name", "SELECT 'hello', \"w\"", 'r', 0, []string{"hello", "w"}, [][]string{{"hello", "w"}}},
		{"expr column name", "SELECT ABS( -1 )", 'r', 0, []string{"ABS( -1 )"}, [][]string{{"1"}}},

		// 错误
		{"unknown column", "SELECT foo", 0xff, 1054, nil, nil},
		{"unknown function", "SELECT NOSUCH(1)", 0xff, 1305, nil, nil},
		{"abs no args", "SELECT ABS()", 0xff, 1582, nil, nil},
		{"abs two args", "SELECT ABS(1, 2)", 0xff, 1582, nil, nil},
		{"substring one arg", "SELECT SUBSTRING('a')", 0xff, 1582, nil, nil},
		{"dangling operator", "SELECT 1 +", 0xff, 1064, nil, nil},
		{"unclosed paren", "SELECT (1 + 2", 0xff, 1064, nil, nil},
		{"two expressions no comma", "SELECT 1 2", 0xff, 1064, nil, nil},
		{"case without end", "SELECT CASE WHEN 1 THEN 2", 0xff, 1064, nil, nil},
		{"empty in list", "SELECT 1 IN ()", 0xff, 1064, nil, nil},
		{"as without name", "SELECT 1 AS", 0xff, 1064, nil, nil},
		{"too deep", "SELECT " + strings.Repeat("(", 150) + "1" + strings.Repeat(")", 150), 0xff, 1064, nil, nil},
		{"repeat too long", "SELECT REPEAT('a', 2000000)", 0xff, 1105, nil, nil},
		{"unsupported operator", "SELECT 2 ^ 3", 0xff, 1064, nil, nil},
		{"from still forwarded", "SELECT 1 FROM t", 0xff, 1046, nil, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := run(t, c, buf, tt.sql)
			if got.kind != tt.wantKind || got.code != tt.wantCode {
				t.Fatalf("%q: kind=%v code=%d, want kind=%v code=%d", tt.sql, got.kind, got.code, tt.wantKind, tt.wantCode)
			}
			if tt.wantCols != nil && !reflect.DeepEqual(got.cols, tt.wantCols) {
				t.Errorf("%q: cols=%v, want %v", tt.sql, got.cols, tt.wantCols)
			}
			if tt.wantRows != nil && !reflect.DeepEqual(got.rows, tt.wantRows) {
				t.Errorf("%q: rows=%v, want %v", tt.sql, got.rows, tt.wantRows)
			}
		})
	}
}

func TestSelectJSON(t *testing.T) {
	c, buf := newTestConn(t)
	doc := `'{"a": {"b": [1, 2, 3]}, "c": "x", "n": 3}'`
	tests := []struct {
		name     string
		sql      string
		wantCode uint16
		wantRows [][]string
	}{
		{"extract", `SELECT JSON_EXTRACT(` + doc + `, '$.a.b[1]'), JSON_EXTRACT(` + doc + `, '$.c'), JSON_EXTRACT(` + doc + `, '$.x')`, 0,
			[][]string{{"2", `"x"`, "NULL"}}},
		{"extract quoted key", `SELECT JSON_EXTRACT('{"a b": 1}', '$."a b"')`, 0, [][]string{{"1"}}},
		{"extract object", `SELECT JSON_EXTRACT(` + doc + `, '$.a')`, 0, [][]string{{`{"b": [1, 2, 3]}`}}},
		{"extract wildcard", `SELECT JSON_EXTRACT('{"a": [1, 2]}', '$.a[*]'), JSON_EXTRACT('{"a": 1, "b": 2}', '$.a', '$.b')`, 0,
			[][]string{{"[1, 2]", "[1, 2]"}}},
		{"arrow", `SELECT ` + doc + ` -> '$.c', ` + doc + ` ->> '$.c', ` + doc + `->>'$.a.b[0]' + 1`, 0,
			[][]string{{`"x"`, "x", "2"}}},
		{"unquote", `SELECT JSON_UNQUOTE('"abc"'), JSON_UNQUOTE('abc'), JSON_VALUE(` + doc + `, '$.c')`, 0, [][]string{{"abc", "abc", "x"}}},
		{"compare json", `SELECT JSON_EXTRACT(` + doc + `, '$.c') = 'x', ` + doc + ` -> '$.n' > 2, ` + doc + ` -> '$.n' = 3`, 0,
			[][]string{{"1", "1", "1"}}},
		{"type", `SELECT JSON_TYPE('{}'), JSON_TYPE('[1]'), JSON_TYPE('"x"'), JSON_TYPE('1'), JSON_TYPE('1.5'), JSON_TYPE('true'), JSON_TYPE('null')`, 0,
			[][]string{{"OBJECT", "ARRAY", "STRING", "INTEGER", "DOUBLE", "BOOLEAN", "NULL"}}},
		{"length", `SELECT JSON_LENGTH('{"a": 1, "b": 2}'), JSON_LENGTH('[1, 2, 3]'), JSON_LENGTH('1'), JSON_LENGTH(` + doc + `, '$.a.b')`, 0,
			[][]string{{"2", "3", "1", "3"}}},
		{"keys", `SELECT JSON_KEYS('{"b": 1, "a": 2, "cc": 3}'), JSON_KEYS('[1]')`, 0, [][]string{{`["a", "b", "cc"]`, "NULL"}}},
		{"contains", `SELECT JSON_CONTAINS('[1, 2, {"a": 3}]', '2'), JSON_CONTAINS('{"a": [1, 2]}', '1', '$.a'), JSON_CONTAINS('[1, 2]', '3'), ` +
			`JSON_CONTAINS('{"a": 1, "b": 2}', '{"a": 1}'), JSON_CONTAINS('["x"]', '"x"')`, 0, [][]string{{"1", "1", "0", "1", "1"}}},
		{"contains path", `SELECT JSON_CONTAINS_PATH('{"a": {"b": 1}}', 'one', '$.a.b', '$.x'), JSON_CONTAINS_PATH('{"a": 1}', 'all', '$.a', '$.x')`, 0,
			[][]string{{"1", "0"}}},
		{"valid", `SELECT JSON_VALID('{"a": 1}'), JSON_VALID('{a'), JSON_VALID('1')`, 0, [][]string{{"1", "0", "1"}}},
		{"array object quote", `SELECT JSON_ARRAY(1, 'a', NULL), JSON_OBJECT('b', 1, 'a', JSON_ARRAY(2)), JSON_QUOTE('a"b')`, 0,
			[][]string{{`[1, "a", null]`, `{"a": [2], "b": 1}`, `"a\"b"`}}},
		{"null arg", `SELECT JSON_EXTRACT(NULL, '$.a'), JSON_LENGTH(NULL)`, 0, [][]string{{"NULL", "NULL"}}},
		{"invalid json", `SELECT JSON_EXTRACT('{a', '$.a')`, 3141, nil},
		{"invalid path", `SELECT JSON_EXTRACT('{}', 'a')`, 3143, nil},
		{"invalid mode", `SELECT JSON_CONTAINS_PATH('{}', 'x', '$.a')`, 3145, nil},
		{"arrow without path", `SELECT '{}' -> 1`, 1064, nil},
		{"arg count", `SELECT JSON_LENGTH()`, 1582, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := run(t, c, buf, tt.sql)
			if tt.wantCode != 0 {
				if got.kind != 0xff || got.code != tt.wantCode {
					t.Fatalf("%q: kind=%v code=%d, want code=%d", tt.sql, got.kind, got.code, tt.wantCode)
				}
				return
			}
			if got.kind != 'r' || !reflect.DeepEqual(got.rows, tt.wantRows) {
				t.Errorf("%q: %+v, want rows %v", tt.sql, got, tt.wantRows)
			}
		})
	}
}

func TestFormatFloat(t *testing.T) {
	tests := []struct {
		in   float64
		want string
	}{
		{0, "0"},
		{1024, "1024"},
		{-1.5, "-1.5"},
		{1.4142135623730951, "1.4142135623730951"},
		{1e20, "1e20"},
		{1.5e-7, "1.5e-7"},
		{1e15, "1e15"},
		{1234567.5, "1234567.5"},
	}
	for _, tt := range tests {
		if got := formatFloat(tt.in); got != tt.want {
			t.Errorf("formatFloat(%v) = %q, want %q", tt.in, got, tt.want)
		}
	}
}
