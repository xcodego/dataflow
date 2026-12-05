package jsonsql

import "sync"

const defaultPlanCacheSize = 64

type planLRU struct {
	mu    sync.Mutex
	max   int
	order []string
	m     map[string]*plan
}

func newPlanLRU(max int) *planLRU {
	if max <= 0 {
		max = defaultPlanCacheSize
	}
	return &planLRU{max: max, m: make(map[string]*plan)}
}

func (c *planLRU) get(sql string) *plan {
	c.mu.Lock()
	defer c.mu.Unlock()
	p, ok := c.m[sql]
	if !ok {
		return nil
	}
	// move to end
	for i, s := range c.order {
		if s == sql {
			c.order = append(c.order[:i], c.order[i+1:]...)
			break
		}
	}
	c.order = append(c.order, sql)
	return p
}

func (c *planLRU) put(sql string, p *plan) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.m[sql]; ok {
		c.m[sql] = p
		return
	}
	for len(c.order) >= c.max {
		old := c.order[0]
		c.order = c.order[1:]
		delete(c.m, old)
	}
	c.m[sql] = p
	c.order = append(c.order, sql)
}
