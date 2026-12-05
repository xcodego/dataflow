package jsonsql

import (
	"bytes"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"dataflow/app"

	"go.uber.org/zap"
)

type udfEntry struct {
	fn UDF
}

type engine struct {
	mu          sync.Mutex
	frozen      bool
	udfs        map[string]udfEntry
	cur         atomic.Pointer[plan]
	schema      WeakSchema
	planGen     atomic.Uint64
	cache       *planLRU
	clock       func() time.Time
	loc         *time.Location
	allowNondet bool
}

type plan struct {
	cp *compiledPlan
}

// New creates an Engine.
func New() Engine {
	return &engine{
		udfs:  make(map[string]udfEntry),
		cache: newPlanLRU(defaultPlanCacheSize),
	}
}

func (e *engine) Register(name string, fn UDF) error {
	name = strings.ToLower(strings.TrimSpace(name))
	if name == "" || fn == nil {
		return fmt.Errorf("invalid udf register")
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.frozen {
		return fmt.Errorf("udf registry is frozen")
	}
	if isBuiltinName(name) {
		return fmt.Errorf("cannot override builtin function %s", name)
	}
	if _, exists := e.udfs[name]; exists {
		return fmt.Errorf("udf %s already registered", name)
	}
	e.udfs[name] = udfEntry{fn: fn}
	logInfo("jsonsql udf registered", zap.String("name", name))
	return nil
}

func (e *engine) Freeze() {
	e.mu.Lock()
	e.frozen = true
	e.mu.Unlock()
	logInfo("jsonsql udf registry frozen")
}

func (e *engine) Compile(sql string) (Plan, error) {
	start := time.Now()
	if cached := e.cache.get(sql); cached != nil {
		return cached, nil
	}
	st, err := parseSQL(sql)
	if err != nil {
		logWarnCompile(sql, err)
		return nil, err
	}
	cp, err := compileStmt(st, e, sql)
	if err != nil {
		logWarnCompile(sql, err)
		return nil, err
	}
	p := &plan{cp: cp}
	e.cache.put(sql, p)
	logInfo("jsonsql compile ok",
		zap.String("hash", p.Hash()),
		zap.Duration("cost", time.Since(start)),
		zap.String("sql", truncateSQL(sql)),
	)
	return p, nil
}

func (e *engine) SetPlan(p Plan) {
	if p == nil {
		e.cur.Store(nil)
		return
	}
	pl, ok := p.(*plan)
	if !ok || pl == nil {
		return
	}
	gen := e.planGen.Add(1)
	e.cur.Store(pl)
	logInfo("jsonsql plan switched",
		zap.Uint64("gen", gen),
		zap.String("hash", pl.Hash()),
		zap.String("sql", truncateSQL(pl.SQL())),
	)
}

func (e *engine) CurrentPlan() Plan {
	p := e.cur.Load()
	if p == nil {
		return nil
	}
	return p
}

func (e *engine) Run(in []byte) ([]byte, error) {
	p := e.cur.Load()
	if p == nil {
		return nil, fmt.Errorf("no plan set")
	}
	return p.Run(in)
}

func (e *engine) SetWeakSchema(s WeakSchema) {
	e.mu.Lock()
	e.schema = s
	e.mu.Unlock()
}

func (e *engine) SetClock(fn func() time.Time) {
	e.mu.Lock()
	e.clock = fn
	e.mu.Unlock()
}

func (e *engine) SetLocation(loc *time.Location) {
	e.mu.Lock()
	e.loc = loc
	e.mu.Unlock()
}

func (e *engine) AllowNondeterministic(allow bool) {
	e.mu.Lock()
	e.allowNondet = allow
	e.mu.Unlock()
}

func (e *engine) RunRows(in []byte, fn func(row []byte) error) error {
	if fn == nil {
		return fmt.Errorf("nil callback")
	}
	p := e.cur.Load()
	if p == nil {
		return fmt.Errorf("no plan set")
	}
	rows, single, ar, err := decodeRoot(in, p.cp.keepKeys)
	if err != nil {
		return err
	}
	defer putArena(ar)
	if single {
		return fmt.Errorf("RunRows expects json array")
	}
	ec := evalPool.Get().(*evalCtx)
	defer evalPool.Put(ec)
	buf := bufPool.Get().(*bytes.Buffer)
	buf.Reset()
	defer bufPool.Put(buf)

	var skipped int
	for _, row := range rows {
		if row.typ != TypeObject {
			skipped++
			continue
		}
		ec.reset(row)
		if p.cp.where != nil {
			wv := evalExpr(p.cp.where, p.cp, ec)
			t, known := wv.asBool3()
			if !known || !t {
				continue
			}
		}
		out := projectRow(p.cp, ec, row)
		buf.Reset()
		if err := encodeVal(out, buf); err != nil {
			return err
		}
		b := make([]byte, buf.Len())
		copy(b, buf.Bytes())
		if err := fn(b); err != nil {
			return err
		}
	}
	if skipped > 0 {
		logWarn("jsonsql skipped non-object rows", skipped, p.Hash())
	}
	return nil
}

func (p *plan) Run(in []byte) ([]byte, error) {
	return runPlan(p.cp, in)
}

func (p *plan) Hash() string { return p.cp.hash }
func (p *plan) SQL() string  { return p.cp.sql }

func truncateSQL(sql string) string {
	const max = 256
	sql = strings.TrimSpace(sql)
	if len(sql) <= max {
		return sql
	}
	return sql[:max] + "..."
}

func logInfo(msg string, fields ...zap.Field) {
	if app.Logger != nil {
		app.Logger.Info(msg, fields...)
	}
}

func logWarnCompile(sql string, err error) {
	if app.Logger != nil {
		app.Logger.Warn("jsonsql compile failed, keep old plan",
			zap.String("sql", truncateSQL(sql)),
			zap.Error(err),
		)
	}
}

func logWarn(msg string, skipped int, hash string) {
	if app.Logger != nil {
		app.Logger.Warn(msg, zap.Int("count", skipped), zap.String("hash", hash))
	}
}
