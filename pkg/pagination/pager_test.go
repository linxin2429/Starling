package pagination_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/pagination"
)

func TestPager(t *testing.T) {
	t.Parallel()
	_, err := pagination.NewPager("short", "")
	require.ErrorContains(t, err, "创建分页器")
	_, err = pagination.NewPager(strings.Repeat("k", 32), "short")
	require.Error(t, err)

	key, old := strings.Repeat("k", 32), strings.Repeat("o", 32)
	prev, err := pagination.NewPager(old, "")
	require.NoError(t, err)
	p, err := pagination.NewPager(key, old)
	require.NoError(t, err)
	require.NotNil(t, p.Codec())

	pg, err := p.Resolve(pagination.Request{PageSize: 2}, "products", "tenant-a")
	require.NoError(t, err)
	assert.Equal(t, int32(2), pg.Size())
	assert.Equal(t, listing.Page{Offset: 0, Limit: 3}, pg.Listing())
	rows, next, err := pagination.Finish(p, pg, []int{1, 2, 3})
	require.NoError(t, err)
	assert.Equal(t, []int{1, 2}, rows)
	require.NotEmpty(t, next)

	pg, err = p.Resolve(pagination.Request{PageSize: 2, PageToken: next}, "products", "tenant-a")
	require.NoError(t, err)
	assert.Equal(t, listing.Page{Offset: 2, Limit: 3}, pg.Listing())
	rows, next, err = pagination.Finish(p, pg, []int{3})
	require.NoError(t, err)
	assert.Equal(t, []int{3}, rows)
	assert.Empty(t, next, "最后一页")

	// 查询条件变化后旧令牌失效；轮换过渡期旧密钥签发的令牌仍可用
	pg, err = p.Resolve(pagination.Request{PageSize: 2}, "products", "tenant-a")
	require.NoError(t, err)
	_, next, err = pagination.Finish(p, pg, []int{1, 2, 3})
	require.NoError(t, err)
	_, err = p.Resolve(pagination.Request{PageSize: 2, PageToken: next}, "products", "tenant-b")
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	oldPage, err := prev.Resolve(pagination.Request{PageSize: 2}, "products", "tenant-a")
	require.NoError(t, err)
	_, oldNext, err := pagination.Finish(prev, oldPage, []int{1, 2, 3})
	require.NoError(t, err)
	_, err = p.Resolve(pagination.Request{PageSize: 2, PageToken: oldNext}, "products", "tenant-a")
	require.NoError(t, err)

	_, err = p.Resolve(pagination.Request{PageToken: "garbage"}, "products", "tenant-a")
	require.ErrorIs(t, err, pagination.ErrInvalidPageToken)
}

func TestPagerFinishTooDeep(t *testing.T) {
	t.Parallel()
	p, err := pagination.NewPager(strings.Repeat("k", 32), "", pagination.WithMaxOffset(2))
	require.NoError(t, err)
	pg, err := p.Resolve(pagination.Request{PageSize: 2, Skip: 2}, "products")
	require.NoError(t, err)
	_, _, err = pagination.Finish(p, pg, []int{1, 2, 3})
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
}

func TestPagerPageSizeLimits(t *testing.T) {
	t.Parallel()
	p, err := pagination.NewPager(strings.Repeat("k", 32), "", pagination.WithPageSizeLimits(1000, 1000))
	require.NoError(t, err)
	pg, err := p.Resolve(pagination.Request{}, "devices:resolveTargets")
	require.NoError(t, err)
	assert.Equal(t, int32(1000), pg.Size(), "page_size=0 取接口默认值")
	pg, err = p.Resolve(pagination.Request{PageSize: 1000}, "devices:resolveTargets")
	require.NoError(t, err)
	assert.Equal(t, int32(1000), pg.Size(), "1000 不被截断")
	assert.Equal(t, listing.Page{Limit: 1001}, pg.Listing())
}
