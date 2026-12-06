package service

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

func TestPager(t *testing.T) {
	t.Parallel()
	_, err := NewPager("short", "")
	require.Error(t, err)

	key, old := strings.Repeat("k", 32), strings.Repeat("o", 32)
	prev, err := NewPager(old, "")
	require.NoError(t, err)
	p, err := NewPager(key, old)
	require.NoError(t, err)

	pg, err := p.Resolve(pagination.Request{PageSize: 2}, "products", "tenant-a")
	require.NoError(t, err)
	assert.Equal(t, int32(2), pg.Size())
	assert.Equal(t, biz.Page{Offset: 0, Limit: 3}, pg.Biz())
	rows, next, err := Finish(p, pg, []int{1, 2, 3})
	require.NoError(t, err)
	assert.Equal(t, []int{1, 2}, rows)
	require.NotEmpty(t, next)

	pg, err = p.Resolve(pagination.Request{PageSize: 2, PageToken: next}, "products", "tenant-a")
	require.NoError(t, err)
	assert.Equal(t, biz.Page{Offset: 2, Limit: 3}, pg.Biz())
	rows, next, err = Finish(p, pg, []int{3})
	require.NoError(t, err)
	assert.Equal(t, []int{3}, rows)
	assert.Empty(t, next, "最后一页")

	// 查询条件变化后旧令牌失效；轮换过渡期旧密钥签发的令牌仍可用
	pg, err = p.Resolve(pagination.Request{PageSize: 2}, "products", "tenant-a")
	require.NoError(t, err)
	_, next, err = Finish(p, pg, []int{1, 2, 3})
	require.NoError(t, err)
	_, err = p.Resolve(pagination.Request{PageSize: 2, PageToken: next}, "products", "tenant-b")
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	oldPage, err := prev.Resolve(pagination.Request{PageSize: 2}, "products", "tenant-a")
	require.NoError(t, err)
	_, oldNext, err := Finish(prev, oldPage, []int{1, 2, 3})
	require.NoError(t, err)
	_, err = p.Resolve(pagination.Request{PageSize: 2, PageToken: oldNext}, "products", "tenant-a")
	require.NoError(t, err)
}
