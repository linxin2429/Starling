package data

import (
	"fmt"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/dekstore"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

// NewDEKStore 创建 productSecret 信封加密使用的 DEKStore（pkg/dekstore，L-13）：pool 为独立的小连接池（product_app），
// 每个方法自开 WithTenant 短事务，绝不加入业务事务。P1 没有平台任务（第 8.3 节），不配置平台连接池，
// 因此 ListStale 返回 dekstore.ErrNoPlatformPool（KEK 轮换的 product dek rewrap 随 P-N-14 提供）。
func NewDEKStore(pool *db.DB, clk clock.Clock, ids biz.IDGenerator) (*dekstore.Store, error) {
	s, err := dekstore.New(ServiceName, pool, nil, clk, ids)
	if err != nil {
		return nil, fmt.Errorf("product: 创建 DEKStore: %w", err)
	}
	return s, nil
}
