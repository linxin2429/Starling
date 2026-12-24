package cache_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/cache"
)

func TestSlot(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		key  string
		want int
	}{
		{"", 0},
		{"123456789", 0x31c3}, // CRC16/XMODEM 校验向量
		{"foo", 12182},
		{"{foo}", 12182},
		{"a{foo}b{bar}", 12182},
		{"{}a{foo}", 7734},
		{"a{foo", 113},
		{"{{bar}}", cache.Slot("{bar")},
		{"iot:cq:tenant:{device}:nid", cache.Slot("device")},
	} {
		assert.Equal(t, tc.want, cache.Slot(tc.key), tc.key)
	}
}

func TestSlotTag(t *testing.T) {
	t.Parallel()
	require.Equal(t, 16384, cache.SlotCount)
	for i, want := range map[int]string{
		0: "06S", 1: "Qi", 2: "5L5", 42: "5kK", 1024: "2VY",
		4095: "6iL", 8192: "8YG", 13254: "00", 13907: "0", 16383: "6ZJ",
	} {
		assert.Equal(t, want, cache.SlotTag(i), "槽号 %d 的代标记不可随版本变更", i)
	}
	seen := make(map[string]bool, cache.SlotCount)
	for i := range cache.SlotCount {
		tag := cache.SlotTag(i)
		if seen[tag] || tag == "" || len(tag) > 4 || cache.Slot(tag) != i {
			t.Fatalf("槽号 %d 的标签 %q 无效或重复", i, tag)
		}
		seen[tag] = true
	}
}

func BenchmarkSlotTag(b *testing.B) {
	for b.Loop() {
		cache.SlotTag(cache.Slot("iot:sess:{Abcd1234.pump-000001}:epoch"))
	}
}
