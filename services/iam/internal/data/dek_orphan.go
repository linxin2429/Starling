package data

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/dekstore"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// OrphanDEKStore 列出并删除孤儿 DEK（设计文档第 6.6 节）：建租户主事务失败后，事务外经 db_dek 池创建的 DEK 留在
// tenant_data_key 中而租户行不存在。列出是平台任务（平台池 + AsPlatform）；删除在 db_dek 池上按租户短事务执行。
// 只由 iam dek rewrap 使用。
type OrphanDEKStore struct {
	pool     *db.DB
	platform *db.DB // 可为 nil
}

var _ biz.OrphanDEKStore = (*OrphanDEKStore)(nil)

// NewOrphanDEKStore 创建 OrphanDEKStore：pool 为 db_dek 连接池；platform 为 iam_platform 的连接池（AllowPlatform），
// 未配置时为 nil（ListOrphanDEKTenants 返回 dekstore.ErrNoPlatformPool）。
func NewOrphanDEKStore(pool, platform *db.DB) *OrphanDEKStore {
	return &OrphanDEKStore{pool: pool, platform: platform}
}

// listOrphanDEKTenantsSQL 列出持有孤儿 DEK 的租户（tenant 是平台级表，平台账号有 SELECT）。
const listOrphanDEKTenantsSQL = `SELECT DISTINCT k.tenant_id FROM tenant_data_key AS k
WHERE NOT EXISTS (SELECT 1 FROM tenant AS t WHERE t.id = k.tenant_id) AND k.created_at < ? AND k.tenant_id > ?
ORDER BY k.tenant_id LIMIT ?`

// ListOrphanDEKTenants 实现 biz.OrphanDEKStore（平台任务：iam_platform + AsPlatform，只读）。
func (s *OrphanDEKStore) ListOrphanDEKTenants(ctx context.Context, before time.Time, after uuid.UUID, limit int,
) ([]uuid.UUID, error) {
	if s.platform == nil {
		return nil, dekstore.ErrNoPlatformPool
	}
	var out []uuid.UUID
	err := s.platform.InTx(db.AsPlatform(ctx), func(ctx context.Context) error {
		out = nil // 序列化失败重试时重新收集
		err := s.platform.Conn(ctx).Raw(listOrphanDEKTenantsSQL, before.UTC(), after, min(limit, maxListLimit)).
			Scan(&out).Error
		return wrap("列出孤儿 DEK", err)
	}, db.ReadOnly())
	return out, err
}

// deleteOrphanDEKsSQL 删除租户的孤儿 DEK；同时要求租户行不存在。
const deleteOrphanDEKsSQL = `DELETE FROM tenant_data_key AS k
WHERE k.tenant_id = ? AND k.created_at < ? AND NOT EXISTS (SELECT 1 FROM tenant AS t WHERE t.id = k.tenant_id)`

// DeleteOrphanDEKs 实现 biz.OrphanDEKStore：db_dek 池上租户 tenantID 的短事务。删除条件同时要求租户行不存在，
// 列出与删除之间租户被创建时不会误删。
func (s *OrphanDEKStore) DeleteOrphanDEKs(ctx context.Context, tenantID uuid.UUID, before time.Time) (int, error) {
	var n int
	err := s.pool.InTx(db.WithTenant(ctx, tenantID.String()), func(ctx context.Context) error {
		res := s.pool.Conn(ctx).Exec(deleteOrphanDEKsSQL, tenantID, before.UTC())
		if res.Error != nil {
			return wrap("删除孤儿 DEK", res.Error)
		}
		n = int(res.RowsAffected)
		return nil
	})
	return n, err
}
