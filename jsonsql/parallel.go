package jsonsql

import (
	"runtime"
	"sync"
)

const parallelThreshold = 512

func runPlanMaybeParallel(cp *compiledPlan, rows []val) ([]val, int) {
	if len(rows) < parallelThreshold || runtime.GOMAXPROCS(0) <= 1 {
		return mapRowsOrdered(cp, rows, 1)
	}
	workers := runtime.GOMAXPROCS(0)
	if workers > 8 {
		workers = 8
	}
	return mapRowsOrdered(cp, rows, workers)
}

func mapRowsOrdered(cp *compiledPlan, rows []val, workers int) ([]val, int) {
	if workers <= 1 {
		return mapRowsSerial(cp, rows)
	}
	type chunkOut struct {
		idx  int
		rows []val
		skip int
	}
	n := len(rows)
	chunkSize := (n + workers - 1) / workers
	ch := make(chan chunkOut, workers)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		start := w * chunkSize
		if start >= n {
			break
		}
		end := start + chunkSize
		if end > n {
			end = n
		}
		wg.Add(1)
		go func(idx, lo, hi int) {
			defer wg.Done()
			part, skip := mapRowsSerial(cp, rows[lo:hi])
			ch <- chunkOut{idx: idx, rows: part, skip: skip}
		}(w, start, end)
	}
	go func() {
		wg.Wait()
		close(ch)
	}()
	parts := make([]chunkOut, workers)
	var skipped int
	for co := range ch {
		parts[co.idx] = co
		skipped += co.skip
	}
	var out []val
	for w := 0; w < workers; w++ {
		if parts[w].rows == nil && w*chunkSize >= n {
			continue
		}
		out = append(out, parts[w].rows...)
	}
	return out, skipped
}

func mapRowsSerial(cp *compiledPlan, rows []val) ([]val, int) {
	ec := evalPool.Get().(*evalCtx)
	defer evalPool.Put(ec)

	var schema WeakSchema
	if cp.engine != nil {
		cp.engine.mu.Lock()
		schema = cp.engine.schema
		cp.engine.mu.Unlock()
	}

	var outRows []val
	var skipped int
	for _, row := range rows {
		if row.typ != TypeObject {
			skipped++
			continue
		}
		if schema != nil {
			row = applyWeakSchema(row, schema)
		}
		// keepKeys already applied during decodeRoot (skip unused top-level fields)
		ec.reset(row)
		if cp.where != nil {
			wv := evalExpr(cp.where, cp, ec)
			t, known := wv.asBool3()
			if !known || !t {
				continue
			}
		}
		outRows = append(outRows, projectRow(cp, ec, row))
	}
	return outRows, skipped
}
