package route

import (
	"bytes"
	"maps"
	"slices"

	"github.com/google/uuid"
)

// Tenants 仅返回已刷新并核实路由的租户快照。写端据此轮询本租户待写批次，不使用跨租户凭证。
func (c *Cache) Tenants() []uuid.UUID {
	c.mu.RLock()
	ids := slices.Collect(maps.Keys(c.storage))
	c.mu.RUnlock()
	slices.SortFunc(ids, func(a, b uuid.UUID) int { return bytes.Compare(a[:], b[:]) })
	return ids
}
