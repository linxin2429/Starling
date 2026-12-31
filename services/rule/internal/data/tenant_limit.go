package data

import (
	"context"
	"time"
	"uuid"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/quota"
	"github.com/linxin2429/Starling/services/rule/internal/biz"
)

// TenantLimit 由规则和订阅共用同一份缓存，在进入写事务之前读取。
func (a *Access) TenantLimit(ctx context.Context, tenant, key string) (int64, error) {
	id, err := uuid.Parse(tenant)
	if err != nil || id == uuid.Nil() || id.String() != tenant {
		return 0, errorx.InvalidField("tenant_id", "租户 ID 不合法")
	}
	limits, err := a.Quotas.Get(serviceCall(ctx), id)
	if err != nil {
		return 0, err
	}
	return limits.Limit(key), nil
}

// rule_quota 只用于串行化。计数必须是取得锁后的独立语句，避免使用等锁前的快照。
func checkRuleLimit(tx *gorm.DB, tenant string, now time.Time, limit int64) error {
	if err := tx.Exec(`INSERT INTO rule_quota(id,tenant_id,quota_type,used,created_at,updated_at)
        VALUES (?,?,'RULE',0,?,?) ON CONFLICT (tenant_id,quota_type) DO NOTHING`,
		idgen.NewV7At(now), tenant, now, now).Error; err != nil {
		return db.MapError(err)
	}
	var id string
	if err := found(tx.Raw(`SELECT id FROM rule_quota WHERE tenant_id=? AND quota_type='RULE' FOR UPDATE`,
		tenant).Scan(&id)); err != nil {
		return err
	}
	var used int64
	if err := tx.Raw(`SELECT count(*) FROM rule_definition WHERE tenant_id=? AND deleted_at IS NULL
        AND kind<>'MANAGED'`, tenant).Scan(&used).Error; err != nil {
		return db.MapError(err)
	}
	return biz.CheckQuota(quota.RulesPerTenant, used, limit)
}
