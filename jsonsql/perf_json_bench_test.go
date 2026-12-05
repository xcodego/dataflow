package jsonsql

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"dataflow/app"

	"go.uber.org/zap"
)

func makeCDCBatch(n int) []byte {
	rows := make([]map[string]any, n)
	for i := 0; i < n; i++ {
		op := "u"
		switch i % 5 {
		case 0:
			op = "c"
		case 4:
			op = "d"
		}
		after := map[string]any{
			"id":     i,
			"user":   fmt.Sprintf("user_%d", i%100),
			"amt":    float64(10+i%50) + 0.5,
			"status": []string{"NEW", "PAID", "SHIP"}[i%3],
			"tags":   []any{"vip", "gold", fmt.Sprintf("t%d", i%7)},
			"ext": map[string]any{
				"city":   []string{"SH", "BJ", "HZ", "SZ"}[i%4],
				"score":  i % 100,
				"nested": map[string]any{"a": i, "b": map[string]any{"c": fmt.Sprintf("v%d", i)}},
			},
		}
		before := map[string]any{
			"id": i, "user": fmt.Sprintf("user_%d", i%100), "amt": float64(i%50), "status": "NEW",
			"tags": []any{"vip"}, "ext": map[string]any{"city": "SH", "score": 0},
		}
		row := map[string]any{
			"op":     op,
			"ts_ms":  int64(1718452245000 + i*1000),
			"source": map[string]any{"db": "shop", "table": "orders", "pos": i},
		}
		if op == "d" {
			row["after"] = nil
			row["before"] = before
		} else if op == "c" {
			row["after"] = after
			row["before"] = nil
		} else {
			row["after"] = after
			row["before"] = before
		}
		rows[i] = row
	}
	b, _ := json.Marshal(rows)
	return b
}

func makeNestedBatch(n int) []byte {
	rows := make([]map[string]any, n)
	for i := 0; i < n; i++ {
		rows[i] = map[string]any{
			"id": i,
			"payload": map[string]any{
				"user": map[string]any{
					"name": fmt.Sprintf("Name_%d", i),
					"age":  18 + i%40,
					"addr": map[string]any{"city": "SH", "zip": 200000 + i%100},
				},
				"items": []any{
					map[string]any{"sku": fmt.Sprintf("S%d", i%20), "qty": i%5 + 1, "price": 9.9},
					map[string]any{"sku": fmt.Sprintf("T%d", i%15), "qty": 1, "price": 1.1},
				},
			},
			"tags": []any{"a", "b", "c", fmt.Sprintf("k%d", i%9)},
		}
	}
	b, _ := json.Marshal(rows)
	return b
}

const (
	sqlCDCComplex = `
SELECT
  coalesce(after.id, before.id) AS id,
  coalesce(after.user, before.user) AS user_name,
  upper(coalesce(after.status, before.status)) AS status,
  cast(coalesce(after.amt, before.amt) AS decimal) AS amount,
  ifnull(json_extract(coalesce(after.ext, before.ext), '$.city'), '') AS city,
  json_extract(coalesce(after.ext, before.ext), '$.nested.b.c') AS nest_c,
  coalesce(after.tags, before.tags) AS tags,
  if(op='d', 'DELETE', if(op='c', 'INSERT', 'UPDATE')) AS dml,
  sprintf('%v:%v:%v', source.db, source.table, coalesce(after.id, before.id)) AS route_key,
  md5(concat(coalesce(after.user, before.user), '-', cast(coalesce(after.id, before.id) AS char))) AS user_hash,
  json_set(coalesce(after.ext, before.ext), '$.flag', if(coalesce(after.amt, before.amt) > 20, 'H', 'L')) AS ext2,
  case op when 'c' then 1 when 'u' then 2 when 'd' then 3 else 0 end AS op_ord
WHERE op IN ('c','u','d')
`

	sqlNestedHeavy = `
SELECT
  id,
  payload.user.name AS name,
  payload.user.age AS age,
  payload.user.addr.city AS city,
  tags[0] AS t0,
  tags[3] AS t3,
  payload->'$.user.name' AS arrow_name,
  payload->>'$.items[0].sku' AS sku0,
  json_length(payload.items) AS item_cnt,
  sprintf('%v<%v>', lower(payload.user.name), payload.user.age) AS label,
  json_set(payload, '$.user.age', payload.user.age + 1) AS aged,
  if(payload.user.age >= 18 AND tags[0] = 'a', 'ok', 'no') AS gate
WHERE payload.user.age BETWEEN 18 AND 50 AND id % 2 = 0
`

	sqlLightProject = `
SELECT
  coalesce(after.id, before.id) AS id,
  coalesce(after.user, before.user) AS user_name,
  op AS __op
WHERE op IN ('c','u','d')
`
)

func benchJSONTransform(b *testing.B, sql string, input []byte, rowsPerOp int) {
	b.Helper()
	eng := New()
	eng.Freeze()
	p, err := eng.Compile(sql)
	if err != nil {
		b.Fatal(err)
	}
	eng.SetPlan(p)
	// warmup
	if _, err := eng.Run(input); err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(len(input)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out, err := eng.Run(input)
		if err != nil {
			b.Fatal(err)
		}
		if len(out) == 0 {
			b.Fatal("empty output")
		}
	}
	b.StopTimer()
	// custom metric: rows processed per second ≈ rowsPerOp * N / seconds
	b.ReportMetric(float64(rowsPerOp), "rows/op")
}

func BenchmarkJSON_CDC_Complex_1k(b *testing.B) {
	in := makeCDCBatch(1000)
	benchJSONTransform(b, sqlCDCComplex, in, 1000)
}

func BenchmarkJSON_CDC_Complex_10k(b *testing.B) {
	in := makeCDCBatch(10000)
	benchJSONTransform(b, sqlCDCComplex, in, 10000)
}

func BenchmarkJSON_Nested_Heavy_1k(b *testing.B) {
	in := makeNestedBatch(1000)
	benchJSONTransform(b, sqlNestedHeavy, in, 1000)
}

func BenchmarkJSON_Nested_Heavy_10k(b *testing.B) {
	in := makeNestedBatch(10000)
	benchJSONTransform(b, sqlNestedHeavy, in, 10000)
}

func BenchmarkJSON_CDC_Light_10k(b *testing.B) {
	in := makeCDCBatch(10000)
	benchJSONTransform(b, sqlLightProject, in, 10000)
}

func BenchmarkJSON_SingleObject_Complex(b *testing.B) {
	batch := makeCDCBatch(1)
	// unwrap to single object for single-event path
	var arr []json.RawMessage
	_ = json.Unmarshal(batch, &arr)
	eng := New()
	eng.Freeze()
	p, err := eng.Compile(sqlCDCComplex)
	if err != nil {
		b.Fatal(err)
	}
	eng.SetPlan(p)
	in := arr[0]
	if _, err := eng.Run(in); err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(len(in)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := eng.Run(in); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(1, "rows/op")
}

type perfRow struct {
	Name        string
	Rows        int
	NsPerOp     int64
	BytesPerOp  int64
	AllocsPerOp int64
	RowsPerSec  float64
	MBPerSec    float64
}

// baselineBeforeSqueeze is the pre-optimization baseline from testdata/perf_json_report.md
// (generated 2026-12-05, encoding/json.Decoder path).
var baselineBeforeSqueeze = map[string]perfRow{
	"CDC_Complex_1k":      {Name: "CDC_Complex_1k", Rows: 1000, NsPerOp: 9038734, BytesPerOp: 26671829, AllocsPerOp: 306955, RowsPerSec: 110635, MBPerSec: 31.41},
	"CDC_Complex_10k":     {Name: "CDC_Complex_10k", Rows: 10000, NsPerOp: 84045535, BytesPerOp: 267885344, AllocsPerOp: 3072879, RowsPerSec: 118983, MBPerSec: 34.25},
	"Nested_Heavy_1k":     {Name: "Nested_Heavy_1k", Rows: 1000, NsPerOp: 5466026, BytesPerOp: 14341152, AllocsPerOp: 174064, RowsPerSec: 182948, MBPerSec: 34.13},
	"Nested_Heavy_10k":    {Name: "Nested_Heavy_10k", Rows: 10000, NsPerOp: 51192399, BytesPerOp: 144559015, AllocsPerOp: 1739424, RowsPerSec: 195341, MBPerSec: 36.81},
	"CDC_Light_10k":       {Name: "CDC_Light_10k", Rows: 10000, NsPerOp: 43948501, BytesPerOp: 140671437, AllocsPerOp: 1475682, RowsPerSec: 227539, MBPerSec: 65.50},
	"SingleObject_Complex": {Name: "SingleObject_Complex", Rows: 1, NsPerOp: 13658, BytesPerOp: 24927, AllocsPerOp: 305, RowsPerSec: 73217, MBPerSec: 16.90},
}

func TestWriteJSONPerfReport(t *testing.T) {
	if testing.Short() {
		t.Skip("skip perf report in short mode")
	}
	if app.Logger == nil {
		app.Logger = zap.NewNop()
	}

	type benchCase struct {
		name string
		rows int
		fn   func(*testing.B)
	}
	cases := []benchCase{
		{"CDC_Complex_1k", 1000, BenchmarkJSON_CDC_Complex_1k},
		{"CDC_Complex_10k", 10000, BenchmarkJSON_CDC_Complex_10k},
		{"Nested_Heavy_1k", 1000, BenchmarkJSON_Nested_Heavy_1k},
		{"Nested_Heavy_10k", 10000, BenchmarkJSON_Nested_Heavy_10k},
		{"CDC_Light_10k", 10000, BenchmarkJSON_CDC_Light_10k},
		{"SingleObject_Complex", 1, BenchmarkJSON_SingleObject_Complex},
	}

	var rows []perfRow
	for _, c := range cases {
		res := testing.Benchmark(c.fn)
		ns := res.NsPerOp()
		sec := float64(ns) / 1e9
		rps := 0.0
		if sec > 0 {
			rps = float64(c.rows) / sec
		}
		mbps := 0.0
		if sec > 0 && res.Bytes > 0 {
			mbps = float64(res.Bytes) / sec / (1024 * 1024)
		}
		rows = append(rows, perfRow{
			Name:        c.name,
			Rows:        c.rows,
			NsPerOp:     ns,
			BytesPerOp:  res.AllocedBytesPerOp(),
			AllocsPerOp: res.AllocsPerOp(),
			RowsPerSec:  rps,
			MBPerSec:    mbps,
		})
		t.Logf("%s: %.0f rows/s, %d ns/op, %d B/op, %d allocs/op",
			c.name, rps, ns, res.AllocedBytesPerOp(), res.AllocsPerOp())
	}

	dir := filepath.Join("testdata")
	_ = os.MkdirAll(dir, 0o755)
	path := filepath.Join(dir, "perf_json_report.md")

	var b strings.Builder
	b.WriteString("# jsonsql JSON 转换性能测试报告\n\n")
	b.WriteString(fmt.Sprintf("- 生成时间: %s\n", time.Now().Format("2006-01-02 15:04:05")))
	b.WriteString("- 范围: **仅 JSON 行级转换**（CDC/嵌套投影），不含聚合 JOIN\n")
	b.WriteString("- 环境: `go test -bench` / `testing.Benchmark`\n\n")

	b.WriteString("## 场景说明\n\n")
	b.WriteString("| 场景 | 行数 | SQL 特征 |\n|---|---:|---|\n")
	b.WriteString("| CDC_Complex_* | 1k/10k | coalesce/json_extract/json_set/sprintf/md5/case/upper/cast + WHERE op |\n")
	b.WriteString("| Nested_Heavy_* | 1k/10k | 深路径/数组下标/`->`/`->>`/json_set/sprintf + WHERE |\n")
	b.WriteString("| CDC_Light_10k | 10k | 轻量投影（对照） |\n")
	b.WriteString("| SingleObject_Complex | 1 | 单事件 object 路径 |\n\n")

	b.WriteString("## 指标说明\n\n")
	b.WriteString("| 指标 | 含义 |\n|---|---|\n")
	b.WriteString("| **rows/s** | 每秒处理多少行 JSON。按「单次 `Run` 的输入行数 ÷ 单次耗时」估算，越高越好。 |\n")
	b.WriteString("| **ns/op** | 每次 `Run`（处理整批输入）平均耗时，单位纳秒（1s = 1e9 ns）。越低越好。 |\n")
	b.WriteString("| **B/op** | 每次 `Run` 平均新分配多少字节内存。越高说明 GC 压力越大。 |\n")
	b.WriteString("| **allocs/op** | 每次 `Run` 平均发生多少次内存分配。次数多通常伴随更多 GC。 |\n")
	b.WriteString("| **吞吐 MB/s** | 每秒处理多少兆字节输入 JSON（按输入 `[]byte` 长度计）。越高越好。 |\n\n")
	b.WriteString("关系简记：`rows/s ≈ 输入行数 / (ns/op / 1e9)`；同一场景下行数放大时，若 rows/s 接近，说明近似线性扩展。\n\n")

	b.WriteString("## 结果（优化后）\n\n")
	b.WriteString("| 场景 | 输入行数 | rows/s | ns/op | B/op | allocs/op | 吞吐 MB/s |\n")
	b.WriteString("|---|---:|---:|---:|---:|---:|---:|\n")
	for _, r := range rows {
		b.WriteString(fmt.Sprintf("| %s | %d | %.0f | %d | %d | %d | %.2f |\n",
			r.Name, r.Rows, r.RowsPerSec, r.NsPerOp, r.BytesPerOp, r.AllocsPerOp, r.MBPerSec))
	}

	b.WriteString("\n## 优化前后对比\n\n")
	b.WriteString("优化内容：手写 JSON 扫描器（字符串零拷贝）+ 按 `keepKeys` 跳过未引用顶层字段 + arena + 手写 encode（去掉 `json.Marshal`）。\n\n")
	b.WriteString("| 场景 | 优化前 rows/s | 优化后 rows/s | 倍率 | 优化前 allocs/op | 优化后 allocs/op | allocs 倍率 |\n")
	b.WriteString("|---|---:|---:|---:|---:|---:|---:|\n")
	for _, r := range rows {
		base, ok := baselineBeforeSqueeze[r.Name]
		if !ok {
			continue
		}
		speedup := 0.0
		if base.RowsPerSec > 0 {
			speedup = r.RowsPerSec / base.RowsPerSec
		}
		allocRatio := 0.0
		if base.AllocsPerOp > 0 {
			allocRatio = float64(r.AllocsPerOp) / float64(base.AllocsPerOp)
		}
		b.WriteString(fmt.Sprintf("| %s | %.0f | %.0f | %.2fx | %d | %d | %.2fx |\n",
			r.Name, base.RowsPerSec, r.RowsPerSec, speedup, base.AllocsPerOp, r.AllocsPerOp, allocRatio))
	}

	b.WriteString("\n## 复杂 CDC SQL（摘要）\n\n```sql\n")
	b.WriteString(strings.TrimSpace(sqlCDCComplex))
	b.WriteString("\n```\n\n## 嵌套投影 SQL（摘要）\n\n```sql\n")
	b.WriteString(strings.TrimSpace(sqlNestedHeavy))
	b.WriteString("\n```\n")

	b.WriteString("\n## 解读\n\n")
	b.WriteString("- 纯 Go 压榨：扫描器 + keepKeys skip + 手写 encode，对比上表「优化前后」\n")
	b.WriteString("- 复杂 CDC 含多次 JSON 路径、`json_set`、`md5`、`sprintf`，仍重于 Light 对照\n")
	b.WriteString("- 单 object 场景看的是「单条 CDC 事件」延迟（`ns/op`），不是批吞吐\n")

	if err := os.WriteFile(path, []byte(b.String()), 0o644); err != nil {
		t.Fatalf("write report: %v", err)
	}
	t.Logf("perf report: %s", path)
}
