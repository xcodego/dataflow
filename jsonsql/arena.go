package jsonsql

import "sync"

// arena is a bump allocator for objKV / val slices used while decoding one Run.
// Slices returned remain valid until Reset; callers must not use them after putArena.
type arena struct {
	kvBuf  []objKV
	valBuf []val
}

var arenaPool = sync.Pool{
	New: func() any { return &arena{} },
}

func getArena() *arena {
	return arenaPool.Get().(*arena)
}

func putArena(a *arena) {
	if a == nil {
		return
	}
	a.Reset()
	arenaPool.Put(a)
}

func (a *arena) Reset() {
	if a == nil {
		return
	}
	a.kvBuf = a.kvBuf[:0]
	a.valBuf = a.valBuf[:0]
}

// allocKV returns a length-0 slice with at least hint capacity, backed by the arena.
func (a *arena) allocKV(hint int) []objKV {
	if hint < 8 {
		hint = 8
	}
	if cap(a.kvBuf)-len(a.kvBuf) < hint {
		n := hint
		if n < 64 {
			n = 64
		}
		if c := cap(a.kvBuf); c*2 > n {
			n = c * 2
		}
		a.kvBuf = make([]objKV, 0, n)
	}
	start := len(a.kvBuf)
	a.kvBuf = a.kvBuf[:start+hint]
	return a.kvBuf[start:start:start+hint]
}

// allocVal returns a length-0 slice with at least hint capacity, backed by the arena.
func (a *arena) allocVal(hint int) []val {
	if hint < 8 {
		hint = 8
	}
	if cap(a.valBuf)-len(a.valBuf) < hint {
		n := hint
		if n < 64 {
			n = 64
		}
		if c := cap(a.valBuf); c*2 > n {
			n = c * 2
		}
		a.valBuf = make([]val, 0, n)
	}
	start := len(a.valBuf)
	a.valBuf = a.valBuf[:start+hint]
	return a.valBuf[start:start:start+hint]
}
