package jsonsql

import (
	"encoding/json"
	"fmt"
	"testing"
)

func BenchmarkProjectFilter(b *testing.B) {
	rows := make([]map[string]any, 1000)
	for i := range rows {
		rows[i] = map[string]any{
			"id": i,
			"payload": map[string]any{
				"user": map[string]any{"name": fmt.Sprintf("u%d", i), "age": 18 + (i % 20)},
			},
			"tags": []any{"a", "b", "c"},
			"a":    i,
			"b":    i * 2,
		}
	}
	raw, _ := json.Marshal(rows)
	eng := New()
	eng.Freeze()
	p, err := eng.Compile(`SELECT id, a + b AS c, payload.user.name AS name, tags[0] AS t WHERE payload.user.age >= 18`)
	if err != nil {
		b.Fatal(err)
	}
	eng.SetPlan(p)

	b.ReportAllocs()
	b.ResetTimer()
	var totalOut int
	for i := 0; i < b.N; i++ {
		out, err := eng.Run(raw)
		if err != nil {
			b.Fatal(err)
		}
		totalOut += len(out)
	}
	_ = totalOut
	// rows/s ≈ 1000 * N / seconds — reported via ns/op
}
