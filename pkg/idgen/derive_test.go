package idgen_test

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
)

const deriveSrc = "0190f3c2-7a1b-7c3d-8e4f-5a6b7c8d9eb0"

// 期望值由独立实现（Python hashlib）按 MQ-28 的定义计算。派生规则上线后不得改变，否则重投的消息无法去重。
func TestDeriveVectors(t *testing.T) {
	t.Parallel()
	src := uuid.MustParse(deriveSrc)
	tests := []struct {
		name string
		seq  uint32
		want string
	}{
		{name: "序号 0 沿用源 ID", seq: 0, want: deriveSrc},
		{name: "序号 1", seq: 1, want: "0190f3c2-7a1b-7b24-8986-76c6700d392d"},
		{name: "序号 2", seq: 2, want: "0190f3c2-7a1b-7185-ae80-34e72dae6ea3"},
		{name: "最大序号", seq: 1<<32 - 1, want: "0190f3c2-7a1b-7958-8b2a-438071f6b19e"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, idgen.Derive(src, tt.seq).String())
		})
	}
}

func TestDeriveNoCollision(t *testing.T) {
	t.Parallel()
	const n = 100_000
	src := idgen.New()
	seen := make(map[uuid.UUID]struct{}, n)
	for seq := range uint32(n) {
		seen[idgen.Derive(src, seq)] = struct{}{}
	}
	assert.Len(t, seen, n)
}

// FuzzDerive 断言：结果确定、是合法的 UUIDv7、时间前缀与源 ID 相同，序号不为 0 时与源 ID 不同。
func FuzzDerive(f *testing.F) {
	src := uuid.MustParse(deriveSrc)
	zero, ones := uuid.UUID{}, uuid.Max
	f.Add(src[:], uint32(0))
	f.Add(src[:], uint32(1))
	f.Add(zero[:], uint32(1))
	f.Add(ones[:], uint32(1<<32-1))
	f.Fuzz(func(t *testing.T, raw []byte, seq uint32) {
		src, err := uuid.FromBytes(raw)
		if err != nil {
			return
		}
		id := idgen.Derive(src, seq)
		require.Equal(t, id, idgen.Derive(src, seq))
		require.Equal(t, src[:6], id[:6], "时间前缀不变")
		if seq == 0 {
			require.Equal(t, src, id)
			return
		}
		require.NotEqual(t, src, id)
		require.Equal(t, uuid.Version(7), id.Version())
		require.Equal(t, uuid.RFC4122, id.Variant())
	})
}
