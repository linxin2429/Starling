package idgen_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/idgen"
)

func TestNewIsTimeOrderedV7(t *testing.T) {
	t.Parallel()
	a := idgen.New()
	assert.Equal(t, uuid.Version(7), a.Version())
	prev := a.String()
	for range 1000 { // 同一毫秒内 google/uuid 以计数器保证单调递增
		next := idgen.NewString()
		require.Less(t, prev, next, "UUIDv7 字符串应单调递增")
		prev = next
	}

	ts, ok := idgen.Timestamp(a)
	require.True(t, ok)
	assert.WithinDuration(t, time.Now(), ts, time.Minute)
	assert.Len(t, idgen.NewString(), 36)
}

func TestParseAndCompact(t *testing.T) {
	t.Parallel()
	id := idgen.New()
	c := idgen.Compact(id)
	assert.Len(t, c, 32)

	back, err := idgen.FromCompact(c)
	require.NoError(t, err)
	assert.Equal(t, id, back)

	parsed, err := idgen.Parse(" " + id.String() + " ")
	require.NoError(t, err)
	assert.Equal(t, id, parsed)
	parsed, err = idgen.Parse(c)
	require.NoError(t, err)
	assert.Equal(t, id, parsed)

	_, err = idgen.Parse("not-a-uuid")
	require.Error(t, err)
	_, err = idgen.FromCompact("abc")
	require.Error(t, err)
	_, err = idgen.FromCompact("zz" + c[2:])
	require.Error(t, err)

	_, ok := idgen.Timestamp(uuid.New())
	assert.False(t, ok, "v4 无时间戳")
}

func TestGenerators(t *testing.T) {
	t.Parallel()
	var g idgen.Generator = idgen.V7{}
	assert.Equal(t, uuid.Version(7), g.New().Version())

	fixed := uuid.MustParse("01900000-0000-7000-8000-000000000001")
	seq := idgen.NewSequence(fixed)
	assert.Equal(t, fixed, seq.New())
	n1, n2 := seq.New(), seq.New()
	assert.NotEqual(t, uuid.Nil, n1)
	assert.NotEqual(t, n1, n2)
}

func TestNewV7At(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 11, 9, 8, 0, 0, 123_456_789, time.UTC)
	id := idgen.NewV7At(at)
	assert.Equal(t, uuid.Version(7), id.Version())
	assert.Equal(t, uuid.RFC4122, id.Variant())
	ts, ok := idgen.Timestamp(id)
	require.True(t, ok)
	assert.Equal(t, at.Truncate(time.Millisecond), ts, "时间前缀为毫秒精度的指定时间")
	assert.NotEqual(t, id, idgen.NewV7At(at), "随机部分不同")
	early, ok := idgen.Timestamp(idgen.NewV7At(time.Unix(-5, 0)))
	require.True(t, ok)
	assert.Equal(t, time.Unix(0, 0).UTC(), early, "纪元之前按 0 处理")
}
