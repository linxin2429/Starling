package subscription

import (
	"context"
	"encoding/hex"
	"strings"

	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
)

// Locator 只存储一次性票据摘要对应的行定位，不能直接产生任何授权。
type Locator struct {
	Client *cache.Client
	Clock  clock.Clock
}

func locatorKey(digest biz.Hash) string { return "iot:rs:ticket:" + hex.EncodeToString(digest[:]) }

// Put 在 PG 短事务前先写定位，失败时应放弃签票。
func (l Locator) Put(ctx context.Context, t biz.Ticket) error {
	ttl := t.Expires.Sub(l.Clock.Now())
	if ttl <= 0 || ttl > biz.TicketTTL {
		return biz.ErrTicket
	}
	result, err := l.Client.SetNX(ctx, locatorKey(t.Token), t.Key.Tenant+"|"+t.ID, ttl).Result()
	if err != nil {
		return biz.ErrUnavailable.WithCause(err)
	}
	if !result {
		return biz.ErrConflict
	}
	return nil
}

// Find 对缓存中的不可信值做结构校验，授权仍需另行查询租户库并条件兑换。
func (l Locator) Find(ctx context.Context, d biz.Hash) (string, string, error) {
	v, err := l.Client.Get(ctx, locatorKey(d)).Result()
	if cache.IsNil(err) {
		return "", "", biz.ErrTicket
	}
	if err != nil {
		return "", "", biz.ErrUnavailable.WithCause(err)
	}
	tenant, id, ok := strings.Cut(v, "|")
	if !ok || !validID(tenant) || !validID(id) {
		return "", "", biz.ErrTicket
	}
	return tenant, id, nil
}

func validID(raw string) bool {
	u, err := idgen.Parse(raw)
	return err == nil && u.Version() == 7 && u.String() == raw
}
