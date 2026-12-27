package lru

import (
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
)

func TestEviction(t *testing.T) {
	t.Parallel()
	c := New[string, int](2, 0, nil)
	c.Add("a", 1)
	c.Add("b", 2)
	_, ok := c.Get("a") // a 成为最近使用
	require.True(t, ok)
	c.Add("c", 3) // 淘汰 b

	_, ok = c.Get("b")
	assert.False(t, ok)
	v, ok := c.Get("a")
	assert.True(t, ok)
	assert.Equal(t, 1, v)
	assert.Equal(t, 2, c.Len())

	c.Add("a", 10) // 覆盖
	v, _ = c.Get("a")
	assert.Equal(t, 10, v)
}

func TestTTL(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	c := New[string, int](10, time.Minute, clk)
	c.Add("a", 1)
	clk.Advance(59 * time.Second)
	_, ok := c.Get("a")
	assert.True(t, ok)
	clk.Advance(time.Second)
	_, ok = c.Get("a")
	assert.False(t, ok, "到期即失效")
	assert.Equal(t, 0, c.Len(), "过期条目在访问时清理")

	calls := 0
	create := func() int { calls++; return calls }
	assert.Equal(t, 1, c.GetOrAdd("b", create))
	assert.Equal(t, 1, c.GetOrAdd("b", create), "命中时不再创建")
	clk.Advance(time.Minute)
	assert.Equal(t, 2, c.GetOrAdd("b", create), "过期后重新创建")
}

func TestGetOrAddEvicts(t *testing.T) {
	t.Parallel()
	c := New[int, int](0, 0, nil) // 容量下限为 1
	c.GetOrAdd(1, func() int { return 1 })
	c.GetOrAdd(2, func() int { return 2 })
	assert.Equal(t, 1, c.Len())
	_, ok := c.Get(1)
	assert.False(t, ok)
}

func TestRemove(t *testing.T) {
	t.Parallel()
	c := New[string, int](10, 0, nil)
	for _, k := range []string{"t1|a", "t1|b", "t2|a"} {
		c.Add(k, 1)
	}
	assert.True(t, c.Remove("t2|a"))
	assert.False(t, c.Remove("t2|a"))
	assert.Equal(t, 2, c.RemoveFunc(func(k string) bool { return strings.HasPrefix(k, "t1|") }))
	assert.Equal(t, 0, c.Len())

	c.Add("x", 1)
	c.Purge()
	assert.Equal(t, 0, c.Len())
	_, ok := c.Get("x")
	assert.False(t, ok)
}

func TestConcurrent(t *testing.T) {
	t.Parallel()
	c := New[int, int](16, 0, nil)
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			for i := range 200 {
				c.Add(i%32, g)
				c.Get(i % 7)
				c.GetOrAdd(i%5, func() int { return i })
			}
		})
	}
	wg.Wait()
	assert.LessOrEqual(t, c.Len(), 16)
}

func TestPeekAndEviction(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(time.Date(2026, 12, 24, 0, 0, 0, 0, time.UTC))
	c := New[string, int](2, time.Minute, clk)
	_, removed := c.AddWithEviction("a", 1)
	assert.False(t, removed)
	c.Add("b", 2)
	_, removed = c.AddWithEviction("b", 22)
	assert.False(t, removed, "覆盖不计淘汰")
	value, found := c.Peek("a")
	assert.True(t, found)
	assert.Equal(t, 1, value)
	evicted, removed := c.AddWithEviction("c", 3)
	assert.True(t, removed)
	assert.Equal(t, 1, evicted, "Peek 不改变顺序")
	_, found = c.Peek("a")
	assert.False(t, found)
	var entries []int
	c.Range(func(_ string, v int) { entries = append(entries, v) })
	assert.Equal(t, []int{3, 22}, entries)
	clk.Advance(time.Minute)
	_, found = c.Peek("c")
	assert.False(t, found)
	assert.Equal(t, 2, c.Len(), "只读操作不清理过期条目")
	c.Range(func(string, int) { t.Error("不应返回过期条目") })
}
