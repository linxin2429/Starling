package service

import (
	"fmt"

	"github.com/dengxinlin/iot-platform/pkg/pagination"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// Pager 封装 page_token 的签名与解析（pkg/pagination，API-50）：令牌绑定查询条件摘要（含租户与全部过滤条件），
// 条件变化后旧令牌失效。
type Pager struct{ codec *pagination.Codec }

// NewPager 创建分页器；previous 为轮换过渡期的旧密钥（可为空）。
func NewPager(key, previous string) (*Pager, error) {
	var opts []pagination.Option
	if previous != "" {
		opts = append(opts, pagination.WithPreviousKeys([]byte(previous)))
	}
	c, err := pagination.NewCodec([]byte(key), opts...)
	if err != nil {
		return nil, fmt.Errorf("iam: 创建分页器: %w", err)
	}
	return &Pager{codec: c}, nil
}

// Page 是一次 offset 分页的解析结果。
type Page struct {
	pos  pagination.Position
	hash string
}

// Resolve 解析分页参数；hashParts 为查询条件（资源名、租户、过滤、排序）。
func (p *Pager) Resolve(req pagination.Request, hashParts ...string) (*Page, error) {
	h := pagination.FilterHash(hashParts...)
	pos, err := p.codec.Resolve(req, h)
	if err != nil {
		return nil, err
	}
	return &Page{pos: pos, hash: h}, nil
}

// Biz 返回给仓储的分页参数（多取 1 条判断是否还有下一页）。
func (pg *Page) Biz() biz.Page {
	return biz.Page{Offset: pg.pos.Offset, Limit: pg.pos.FetchSize()}
}

// Size 返回规范化后的页大小。
func (pg *Page) Size() int32 { return pg.pos.PageSize }

// Finish 截断多取的一条并返回下一页令牌。
func Finish[T any](p *Pager, pg *Page, rows []T) ([]T, string, error) {
	next, err := p.codec.NextOffset(pg.pos, len(rows), pg.hash)
	if err != nil {
		return nil, "", err
	}
	return pagination.Trim(pg.pos, rows), next, nil
}
