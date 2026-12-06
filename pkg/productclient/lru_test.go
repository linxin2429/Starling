package productclient

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func lruKeys(l *lru[string, int]) []string {
	var out []string
	l.each(func(k string, _ int) { out = append(out, k) })
	return out
}

func TestLRU(t *testing.T) {
	t.Parallel()
	l := newLRU[string, int](3)
	l.put("a", 1)
	l.put("b", 2)
	l.put("c", 3)
	assert.Equal(t, []string{"c", "b", "a"}, lruKeys(l), "从新到旧")

	v, ok := l.get("a")
	assert.True(t, ok)
	assert.Equal(t, 1, v)
	assert.Equal(t, []string{"a", "c", "b"}, lruKeys(l), "get 标记为最近访问")
	v, ok = l.peek("b")
	assert.True(t, ok)
	assert.Equal(t, 2, v)
	assert.Equal(t, []string{"a", "c", "b"}, lruKeys(l), "peek 不改变顺序")

	l.put("d", 4)
	assert.Equal(t, []string{"d", "a", "c"}, lruKeys(l), "超出容量淘汰最久未访问的 b")
	_, ok = l.get("b")
	assert.False(t, ok)
	_, ok = l.peek("b")
	assert.False(t, ok)

	l.put("c", 30)
	assert.Equal(t, []string{"c", "d", "a"}, lruKeys(l), "覆盖时标记为最近访问")
	v, _ = l.peek("c")
	assert.Equal(t, 30, v)

	l.remove("d")
	l.remove("missing")
	assert.Equal(t, []string{"c", "a"}, lruKeys(l))
	l.remove("a")
	l.remove("c")
	assert.Equal(t, 0, l.len())
	assert.Empty(t, lruKeys(l))
	l.put("e", 5)
	assert.Equal(t, []string{"e"}, lruKeys(l), "清空后可继续使用")
}

// TestLRUCost：按值累计成本，超出上限时从最久未访问的条目开始淘汰；覆盖与删除同步扣减成本。
func TestLRUCost(t *testing.T) {
	t.Parallel()
	l := newCostLRU[string](10, 10, func(v int) int { return v })
	l.put("a", 4)
	l.put("b", 4)
	assert.Equal(t, 8, l.used)
	l.put("c", 4)
	assert.Equal(t, []string{"c", "b"}, lruKeys(l), "超出成本上限淘汰 a")
	assert.Equal(t, 8, l.used)

	l.put("b", 7)
	assert.Equal(t, []string{"b"}, lruKeys(l), "覆盖后成本变大，淘汰 c")
	assert.Equal(t, 7, l.used)
	l.put("b", 1)
	assert.Equal(t, 1, l.used, "覆盖后成本变小")

	l.put("huge", 11)
	assert.Empty(t, lruKeys(l), "单个条目超过上限时不保留")
	assert.Zero(t, l.used)
	l.put("d", 3)
	l.remove("d")
	assert.Zero(t, l.used, "删除时扣减成本")
}
