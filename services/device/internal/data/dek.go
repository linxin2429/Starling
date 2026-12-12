package data

import (
	"fmt"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/dekstore"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// NewDEKStore 创建 deviceSecret 信封加密使用的 DEKStore（pkg/dekstore，L-13）：pool 为独立的小连接池（device_app），
// 每个方法自开 WithTenant 短事务，绝不加入业务事务。KEK 轮换的 DEK 重新包装随 L-25 提供（D-N-17），P1 不传平台池，
// 因此 ListStale 返回 dekstore.ErrNoPlatformPool。
func NewDEKStore(pool *db.DB, clk clock.Clock, ids biz.IDGenerator) (*dekstore.Store, error) {
	s, err := dekstore.New(ServiceName, pool, nil, clk, ids)
	if err != nil {
		return nil, fmt.Errorf("device: 创建 DEKStore: %w", err)
	}
	return s, nil
}
