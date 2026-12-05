package jsonsql

import "time"

// callCtx carries engine-bound context into builtins.
type callCtx struct {
	eng *engine
}

func (c callCtx) now() time.Time {
	if c.eng != nil && c.eng.clock != nil {
		return c.eng.clock()
	}
	return time.Now()
}

func (c callCtx) loc() *time.Location {
	if c.eng != nil && c.eng.loc != nil {
		return c.eng.loc
	}
	return time.Local
}

func (c callCtx) allowNondet() bool {
	return c.eng != nil && c.eng.allowNondet
}

func nondetOrNull(ctx CallCtx) (Value, bool) {
	cc, ok := ctx.(callCtx)
	if !ok || !cc.allowNondet() {
		return Null(), false
	}
	return nil, true
}
