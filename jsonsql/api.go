package jsonsql

import "time"

// Engine is the engine entry: UDF lifecycle + SQL hot reload + run with current plan.
type Engine interface {
	Register(name string, fn UDF) error
	Freeze()

	Compile(sql string) (Plan, error)
	SetPlan(p Plan)
	CurrentPlan() Plan

	Run(in []byte) (out []byte, err error)

	// SetWeakSchema installs optional field type hints (M2). Pass nil to clear.
	SetWeakSchema(s WeakSchema)
	// RunRows streams each output row object to fn (array input only).
	RunRows(in []byte, fn func(row []byte) error) error

	// SetClock injects time source for NOW()/CURDATE() etc. nil resets to time.Now.
	SetClock(fn func() time.Time)
	// SetLocation sets timezone for datetime functions. nil => time.Local.
	SetLocation(loc *time.Location)
	// AllowNondeterministic enables RAND/RANDOM_BYTES; default false (returns NULL).
	AllowNondeterministic(allow bool)
}

// Plan is an immutable compile result; safe for concurrent Run.
type Plan interface {
	Run(in []byte) (out []byte, err error)
	Hash() string
	SQL() string
}

// UDF is a Go-implemented custom function.
type UDF func(ctx CallCtx, args []Value) (Value, error)

// CallCtx is reserved for future per-call context.
type CallCtx interface{}
