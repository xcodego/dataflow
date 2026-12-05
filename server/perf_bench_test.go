package server

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// 代表性热路径 SQL：含注释、字符串转义、反引号、多列与 WHERE/LIMIT。
const sqlTokenizeComplex = `
/* meta */ SELECT ` + "`user.id`" + `, msg, n, ok
FROM db.logs -- tail
WHERE level = 'warn' AND msg LIKE 'a\\%c' AND n BETWEEN 1 AND 100
ORDER BY n DESC
LIMIT 10 OFFSET 20;
`

const sqlSelectWithLimit = `
SELECT id, name, amount FROM orders
WHERE status = 'PAID' AND amount > 10
LIMIT 100 OFFSET 0
`

const sqlInsert20 = `INSERT INTO logs (msg, n, ok, level, host) VALUES ` +
	`('a', 1, TRUE, 'info', 'h1'), ('b', 2, FALSE, 'warn', 'h2'), ('c', 3, TRUE, 'error', 'h3'), ` +
	`('d', 4, FALSE, 'info', 'h4'), ('e', 5, TRUE, 'warn', 'h5'), ('f', 6, FALSE, 'error', 'h6'), ` +
	`('g', 7, TRUE, 'info', 'h7'), ('h', 8, FALSE, 'warn', 'h8'), ('i', 9, TRUE, 'error', 'h9'), ` +
	`('j', 10, FALSE, 'info', 'h10'), ('k', 11, TRUE, 'warn', 'h11'), ('l', 12, FALSE, 'error', 'h12'), ` +
	`('m', 13, TRUE, 'info', 'h13'), ('n', 14, FALSE, 'warn', 'h14'), ('o', 15, TRUE, 'error', 'h15'), ` +
	`('p', 16, FALSE, 'info', 'h16'), ('q', 17, TRUE, 'warn', 'h17'), ('r', 18, FALSE, 'error', 'h18'), ` +
	`('s', 19, TRUE, 'info', 'h19'), ('t', 20, FALSE, 'warn', 'h20')`

const sqlUpdateMulti = `UPDATE db.logs SET msg = 'x', n = -2.5, ok = TRUE, ` + "`user.id`" + ` = 7 WHERE _id = 'a'`

const sqlKafkaSelect = `SELECT partition, offset, key, value FROM orders WHERE partition = 3 LIMIT 10, 50`

const sqlSelectExprArith = `SELECT 102960 * 4, 1 + 2 * 3, (1 + 2) * 3, 10 / 4, 0.1 + 0.2, 10 DIV 4, 10 % 4, -2 * -3`

const sqlSelectExprFuncs = `SELECT UPPER(CONCAT('a', 1, 2.5)), ROUND(1.567, 2), SUBSTRING('abcdef', 2, 3), ` +
	`ABS(-5.5), GREATEST(1, 5, 3), CASE WHEN 1 > 2 THEN 'a' WHEN 2 > 1 THEN 'b' ELSE 'c' END, ` +
	`JSON_EXTRACT('{"a":{"b":[1,2,3]}}', '$.a.b[1]'), IFNULL(NULL, 'x'), LENGTH('中文')`

const jsonObjectSample = `{"op":"u","ts_ms":1718452245000,"after":{"id":1,"user":"u1","amt":12.5,"tags":["vip","gold"],` +
	`"ext":{"city":"SH","score":9,"nested":{"a":1,"b":{"c":"v1"}}}},"before":{"id":1,"user":"u1","amt":10}}`

const jsonPathDeep = `$.after.ext.nested.b.c`

func BenchmarkTokenize_Complex(b *testing.B) {
	b.SetBytes(int64(len(sqlTokenizeComplex)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := tokenize(sqlTokenizeComplex); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkStripComments_Complex(b *testing.B) {
	b.SetBytes(int64(len(sqlTokenizeComplex)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := stripComments(sqlTokenizeComplex); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkCheckSQL_Pipeline(b *testing.B) {
	b.SetBytes(int64(len(sqlSelectWithLimit)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		toks, spans, err := tokenizeSpans(sqlSelectWithLimit)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := checkSQL(toks); err != nil {
			b.Fatal(err)
		}
		if err := checkSQLRules(sqlSelectWithLimit, toks); err != nil {
			b.Fatal(err)
		}
		// 对齐 forwardSQL：复用 spans 去注释，不再二次分词
		_ = stripCommentSpans(sqlSelectWithLimit, spans)
	}
}

func BenchmarkParseInsert_20Rows(b *testing.B) {
	b.SetBytes(int64(len(sqlInsert20)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		toks, err := tokenize(sqlInsert20)
		if err != nil {
			b.Fatal(err)
		}
		p := &parser{toks: toks}
		if !p.kw("INSERT") {
			b.Fatal("not INSERT")
		}
		if _, err := parseInsert(p); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkParseUpdate_MultiSet(b *testing.B) {
	b.SetBytes(int64(len(sqlUpdateMulti)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		toks, err := tokenize(sqlUpdateMulti)
		if err != nil {
			b.Fatal(err)
		}
		p := &parser{toks: toks}
		if !p.kw("UPDATE") {
			b.Fatal("not UPDATE")
		}
		if _, err := parseUpdate(p); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkParseKafkaSelect(b *testing.B) {
	old := maxLimit.cur.Load()
	maxLimit.cur.Store(1000)
	b.Cleanup(func() { maxLimit.cur.Store(old) })

	b.SetBytes(int64(len(sqlKafkaSelect)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := parseKafkaSelectBench(sqlKafkaSelect); err != nil {
			b.Fatal(err)
		}
	}
}

func parseKafkaSelectBench(sql string) error {
	toks, err := tokenize(sql)
	if err != nil {
		return err
	}
	p := &parser{toks: toks}
	if !p.kw("SELECT") {
		return syntaxErr(p.peek().text)
	}
	items, err := parseKafkaSelectItems(p)
	if err != nil {
		return err
	}
	if _, err := kafkaSelectMode(items); err != nil {
		return err
	}
	if !p.kw("FROM") {
		return syntaxErr(p.peek().text)
	}
	if _, err := kafkaTopicName(p); err != nil {
		return err
	}
	if p.kw("WHERE") {
		if _, err := parseKafkaSelectWhere(p); err != nil {
			return err
		}
	}
	if !p.kw("LIMIT") {
		return newErr(1105, "HY000", "SELECT must have a LIMIT clause")
	}
	if err := checkLimit(p.toks[p.pos:]); err != nil {
		return err
	}
	if _, _, err := parseLimitNums(p); err != nil {
		return err
	}
	if !p.done() {
		return syntaxErr(p.peek().text)
	}
	return nil
}

func BenchmarkSelectExpr_Arith(b *testing.B) {
	benchSelectExpr(b, sqlSelectExprArith)
}

func BenchmarkSelectExpr_Funcs(b *testing.B) {
	benchSelectExpr(b, sqlSelectExprFuncs)
}

// benchSelectExpr 测无 FROM 的 SELECT 完整网关路径（含鉴权查 meta、表达式求值、写结果集）。
func benchSelectExpr(b *testing.B, sql string) {
	c, buf := newTestConn(b)
	ctx := context.Background()
	buf.Reset()
	c.seq = 1
	if err := c.query(ctx, sql); err != nil {
		b.Fatal(err)
	}
	if err := c.w.Flush(); err != nil {
		b.Fatal(err)
	}

	b.SetBytes(int64(len(sql)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		buf.Reset()
		c.seq = 1
		if err := c.query(ctx, sql); err != nil {
			b.Fatal(err)
		}
		if err := c.w.Flush(); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkParseJSON_Object(b *testing.B) {
	b.SetBytes(int64(len(jsonObjectSample)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok := parseJSON(jsonObjectSample); !ok {
			b.Fatal("parseJSON failed")
		}
	}
}

func BenchmarkParseJSONPath_Deep(b *testing.B) {
	b.SetBytes(int64(len(jsonPathDeep)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, _, ok := parseJSONPath(jsonPathDeep); !ok {
			b.Fatal("parseJSONPath failed")
		}
	}
}

type serverPerfRow struct {
	Name        string
	NsPerOp     int64
	BytesPerOp  int64
	AllocsPerOp int64
	OpsPerSec   float64
	MBPerSec    float64
}

// baselineBeforeHotPathOpt 来自优化前 testdata/perf_server_report.md（2026-12-05）。
var baselineBeforeHotPathOpt = map[string]serverPerfRow{
	"Tokenize_Complex":      {OpsPerSec: 1113586, AllocsPerOp: 20, BytesPerOp: 3680},
	"StripComments_Complex": {OpsPerSec: 827130, AllocsPerOp: 26, BytesPerOp: 4184},
	"CheckSQL_Pipeline":     {OpsPerSec: 1243781, AllocsPerOp: 21, BytesPerOp: 2680},
	"ParseInsert_20Rows":    {OpsPerSec: 107735, AllocsPerOp: 377, BytesPerOp: 32928},
	"ParseUpdate_MultiSet":  {OpsPerSec: 1016260, AllocsPerOp: 38, BytesPerOp: 3112},
	"ParseKafkaSelect":      {OpsPerSec: 1278772, AllocsPerOp: 18, BytesPerOp: 2844},
	"SelectExpr_Arith":      {OpsPerSec: 73035, AllocsPerOp: 256, BytesPerOp: 12032},
	"SelectExpr_Funcs":      {OpsPerSec: 42715, AllocsPerOp: 447, BytesPerOp: 26676},
	"ParseJSON_Object":      {OpsPerSec: 288434, AllocsPerOp: 74, BytesPerOp: 3814},
	"ParseJSONPath_Deep":    {OpsPerSec: 8000000, AllocsPerOp: 4, BytesPerOp: 480},
}

func TestWriteServerPerfReport(t *testing.T) {
	if testing.Short() {
		t.Skip("skip perf report in short mode")
	}

	type benchCase struct {
		name string
		fn   func(*testing.B)
	}
	cases := []benchCase{
		{"Tokenize_Complex", BenchmarkTokenize_Complex},
		{"StripComments_Complex", BenchmarkStripComments_Complex},
		{"CheckSQL_Pipeline", BenchmarkCheckSQL_Pipeline},
		{"ParseInsert_20Rows", BenchmarkParseInsert_20Rows},
		{"ParseUpdate_MultiSet", BenchmarkParseUpdate_MultiSet},
		{"ParseKafkaSelect", BenchmarkParseKafkaSelect},
		{"SelectExpr_Arith", BenchmarkSelectExpr_Arith},
		{"SelectExpr_Funcs", BenchmarkSelectExpr_Funcs},
		{"ParseJSON_Object", BenchmarkParseJSON_Object},
		{"ParseJSONPath_Deep", BenchmarkParseJSONPath_Deep},
	}

	var rows []serverPerfRow
	for _, c := range cases {
		res := testing.Benchmark(c.fn)
		ns := res.NsPerOp()
		sec := float64(ns) / 1e9
		ops := 0.0
		if sec > 0 {
			ops = 1 / sec
		}
		mbps := 0.0
		if sec > 0 && res.Bytes > 0 {
			mbps = float64(res.Bytes) / sec / (1024 * 1024)
		}
		if res.N == 0 || ns <= 0 {
			t.Fatalf("%s: benchmark produced no timing (N=%d ns/op=%d); check setup/SQL", c.name, res.N, ns)
		}
		rows = append(rows, serverPerfRow{
			Name:        c.name,
			NsPerOp:     ns,
			BytesPerOp:  res.AllocedBytesPerOp(),
			AllocsPerOp: res.AllocsPerOp(),
			OpsPerSec:   ops,
			MBPerSec:    mbps,
		})
		t.Logf("%s: %.0f ops/s, %d ns/op, %d B/op, %d allocs/op",
			c.name, ops, ns, res.AllocedBytesPerOp(), res.AllocsPerOp())
	}

	dir := filepath.Join("testdata")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	path := filepath.Join(dir, "perf_server_report.md")

	var b strings.Builder
	b.WriteString("# server 热路径性能测试报告\n\n")
	b.WriteString(fmt.Sprintf("- 生成时间: %s\n", time.Now().Format("2006-01-02 15:04:05")))
	b.WriteString("- 范围: **纯 Go 热路径**（词法 / 注释剥离 / SQL 校验 / DML·Kafka 解析 / 无 FROM SELECT 表达式 / JSON 辅助），不含真实后端 IO、不含拉起 Dataflow 进程\n")
	b.WriteString("- 环境: `go test -bench` / `testing.Benchmark`\n\n")

	b.WriteString("## 场景说明\n\n")
	b.WriteString("| 场景 | 测什么 |\n|---|---|\n")
	b.WriteString("| Tokenize_Complex | 复杂 SQL 分词（注释、字符串转义、反引号、LIMIT/OFFSET） |\n")
	b.WriteString("| StripComments_Complex | 去掉注释后拼回原文（转发 MySQL 前） |\n")
	b.WriteString("| CheckSQL_Pipeline | tokenize + checkSQL + checkSQLRules（转发前校验） |\n")
	b.WriteString("| ParseInsert_20Rows | 20 行 INSERT VALUES 解析 |\n")
	b.WriteString("| ParseUpdate_MultiSet | 多列 UPDATE SET 解析 |\n")
	b.WriteString("| ParseKafkaSelect | Kafka SELECT 列/WHERE/LIMIT 解析 |\n")
	b.WriteString("| SelectExpr_Arith | 无 FROM SELECT 算术表达式（含鉴权 + 写结果集） |\n")
	b.WriteString("| SelectExpr_Funcs | 字符串/数学/CASE/JSON/IFNULL 等函数（含鉴权 + 写结果集） |\n")
	b.WriteString("| ParseJSON_Object | `parseJSON` 解析 CDC 风格对象 |\n")
	b.WriteString("| ParseJSONPath_Deep | `parseJSONPath` 深路径 |\n\n")

	b.WriteString("## 指标说明\n\n")
	b.WriteString("| 指标 | 含义 |\n|---|---|\n")
	b.WriteString("| **ops/s** | 每秒完成多少次该热路径调用。越高越好。 |\n")
	b.WriteString("| **ns/op** | 单次调用平均耗时（纳秒）。越低越好。 |\n")
	b.WriteString("| **B/op** | 单次调用平均新分配字节。越高 GC 压力越大。 |\n")
	b.WriteString("| **allocs/op** | 单次调用平均分配次数。 |\n")
	b.WriteString("| **吞吐 MB/s** | 按输入 SQL/JSON 字节长度计的吞吐。 |\n\n")
	b.WriteString("关系简记：`ops/s ≈ 1e9 / ns/op`。\n\n")

	b.WriteString("## 结果（优化后）\n\n")
	b.WriteString("| 场景 | ops/s | ns/op | B/op | allocs/op | 吞吐 MB/s |\n")
	b.WriteString("|---|---:|---:|---:|---:|---:|\n")
	for _, r := range rows {
		b.WriteString(fmt.Sprintf("| %s | %.0f | %d | %d | %d | %.2f |\n",
			r.Name, r.OpsPerSec, r.NsPerOp, r.BytesPerOp, r.AllocsPerOp, r.MBPerSec))
	}

	b.WriteString("\n## 优化前后对比\n\n")
	b.WriteString("优化内容：无转义字符串/反引号零拷贝；tokenize 预估容量；INSERT 行列预分配；负数 literal 避免临时拼接；stripComments 无注释快路径 + Grow；转发链复用 spans（少重复分词）。\n\n")
	b.WriteString("| 场景 | 优化前 ops/s | 优化后 ops/s | 倍率 | 优化前 allocs/op | 优化后 allocs/op | allocs 倍率 |\n")
	b.WriteString("|---|---:|---:|---:|---:|---:|---:|\n")
	for _, r := range rows {
		base, ok := baselineBeforeHotPathOpt[r.Name]
		if !ok {
			continue
		}
		speedup := 0.0
		if base.OpsPerSec > 0 {
			speedup = r.OpsPerSec / base.OpsPerSec
		}
		allocRatio := 0.0
		if base.AllocsPerOp > 0 {
			allocRatio = float64(r.AllocsPerOp) / float64(base.AllocsPerOp)
		}
		b.WriteString(fmt.Sprintf("| %s | %.0f | %.0f | %.2fx | %d | %d | %.2fx |\n",
			r.Name, base.OpsPerSec, r.OpsPerSec, speedup, base.AllocsPerOp, r.AllocsPerOp, allocRatio))
	}

	b.WriteString("\n## 解读\n\n")
	b.WriteString("- Tokenize / StripComments / CheckSQL 是每条转发 SQL 的固定前置成本\n")
	b.WriteString("- ParseInsert / ParseUpdate / ParseKafkaSelect 是网关自研解析路径，不进后端\n")
	b.WriteString("- SelectExpr_* 走完整 `query`：含 `require` 查 sqlite 权限与结果集协议写出，延迟高于纯解析属预期\n")
	b.WriteString("- ParseJSON_* 供表达式 JSON 函数使用，与 `jsonsql` 包的行级转换压测互补\n")
	b.WriteString("- 本次优化主要压分配：INSERT 多行与无转义字面量收益最大；SelectExpr 仍受鉴权/协议路径主导\n")

	if err := os.WriteFile(path, []byte(b.String()), 0o644); err != nil {
		t.Fatalf("write report: %v", err)
	}
	t.Logf("perf report: %s", path)
}
