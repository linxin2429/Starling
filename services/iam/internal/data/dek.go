package data

import (
	"fmt"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/dekstore"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// NewDEKStore 创建信封加密使用的 DEKStore（pkg/dekstore，L-13，设计第 8.3 节）：pool 为独立的 db_dek 连接池，
// 每个方法自开 WithTenant 短事务，绝不加入业务事务；platform 为 iam_platform 的连接池（AllowPlatform），
// 只用于 iam dek rewrap 的 ListStale，未配置时为 nil（ListStale 返回 dekstore.ErrNoPlatformPool）。
// tenant_data_key 由 iam 自己的迁移创建（20261111010100、20261111019000），不登记 dekstore.Migration。
func NewDEKStore(pool, platform *db.DB, clk clock.Clock, ids biz.IDGenerator) (*dekstore.Store, error) {
	s, err := dekstore.New(ServiceName, pool, platform, clk, ids)
	if err != nil {
		return nil, fmt.Errorf("iam: 创建 DEKStore: %w", err)
	}
	return s, nil
}
