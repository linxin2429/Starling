package pagination

import (
	"fmt"

	"github.com/linxin2429/Starling/pkg/listing"
)

// Pager 封装管理列表 offset 分页的 page_token 签名与解析（API-50）：令牌绑定查询条件摘要（含租户与全部过滤条件），
// 条件变化后旧令牌失效。并发安全。
type Pager struct{ codec *Codec }

// NewPager 创建分页器；key 为当前签名密钥，previous 为轮换过渡期的旧密钥（可为空），opts 为附加的 Codec 选项
// （如 WithPageSizeLimits）。
func NewPager(key, previous string, opts ...Option) (*Pager, error) {
	if previous != "" {
		opts = append([]Option{WithPreviousKeys([]byte(previous))}, opts...)
	}
	c, err := NewCodec([]byte(key), opts...)
	if err != nil {
		return nil, fmt.Errorf("pagination: 创建分页器: %w", err)
	}
	return &Pager{codec: c}, nil
}

// Codec 返回底层的 Codec，供键集游标等 offset 之外的分页使用。
func (p *Pager) Codec() *Codec { return p.codec }

// Page 是一次 offset 分页的解析结果。
type Page struct {
	pos  Position
	hash string
}

// Resolve 规范化分页参数并解析 page_token；hashParts 为查询条件（资源集合名、租户、过滤、排序），
// 计算 FilterHash 后绑定到令牌。
func (p *Pager) Resolve(req Request, hashParts ...string) (*Page, error) {
	h := FilterHash(hashParts...)
	pos, err := p.codec.Resolve(req, h)
	if err != nil {
		return nil, err
	}
	return &Page{pos: pos, hash: h}, nil
}

// Listing 返回给仓储的分页参数（多取 1 条判断是否还有下一页）。
func (pg *Page) Listing() listing.Page {
	return listing.Page{Offset: pg.pos.Offset, Limit: pg.pos.FetchSize()}
}

// Size 返回规范化后的页大小。
func (pg *Page) Size() int32 { return pg.pos.PageSize }

// Finish 截断多取的一条并返回下一页令牌（没有下一页时为空串）。
func Finish[T any](p *Pager, pg *Page, rows []T) ([]T, string, error) {
	next, err := p.codec.NextOffset(pg.pos, len(rows), pg.hash)
	if err != nil {
		return nil, "", err
	}
	return Trim(pg.pos, rows), next, nil
}
