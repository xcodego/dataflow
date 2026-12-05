package jsonsql

import (
	"strings"
)

// applyWeakSchema coerces object fields according to hints (field -> type name).
func applyWeakSchema(row val, schema WeakSchema) val {
	if schema == nil || row.typ != TypeObject {
		return row
	}
	changed := false
	kvs := make([]objKV, len(row.obj))
	copy(kvs, row.obj)
	for i, kv := range kvs {
		hint, ok := schema[kv.k]
		if !ok {
			continue
		}
		nv := doCast(kv.v, strings.ToLower(hint))
		if nv.typ != kv.v.typ || nv.i != kv.v.i || nv.f != kv.v.f || nv.s != kv.v.s || nv.b != kv.v.b {
			kvs[i].v = nv
			changed = true
		}
	}
	if !changed {
		return row
	}
	out := objectVal(kvs)
	out.ensureObjM()
	return out
}

// topLevelKeysFromPaths returns top-level object keys referenced by path lists.
func topLevelKeysFromPaths(paths [][]pathSeg) map[string]struct{} {
	out := make(map[string]struct{})
	for _, p := range paths {
		if len(p) == 0 {
			continue
		}
		if p[0].kind == pathKey {
			out[p[0].key] = struct{}{}
		}
	}
	return out
}

// pruneObjectToKeys drops object fields not in keep (on-demand light prune after decode).
func pruneObjectToKeys(row val, keep map[string]struct{}) val {
	if row.typ != TypeObject || keep == nil || len(keep) == 0 {
		return row
	}
	kvs := make([]objKV, 0, len(keep))
	for _, kv := range row.obj {
		if _, ok := keep[kv.k]; ok {
			kvs = append(kvs, kv)
		}
	}
	out := objectVal(kvs)
	out.ensureObjM()
	return out
}
