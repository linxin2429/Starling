package dlq

import (
	"context"
	"fmt"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/services/data/internal/biz"
)

// Quota 在任务创建和终态事务内更新活动任务数。
type Quota struct {
	Max   int
	Clock clock.Clock
	IDs   idgen.Generator
}

func (q *Quota) reserve(ctx context.Context, tx *gorm.DB, t *lro.Task) error {
	now := q.Clock.Now().UTC()
	if err := tx.WithContext(ctx).Exec(`INSERT INTO data_tenant_usage
		(id,tenant_id,created_by,updated_by,created_at,updated_at)
		VALUES (?,?,?,?,?,?) ON CONFLICT (tenant_id) DO NOTHING`,
		q.IDs.New(), t.TenantID, t.CreatedBy, t.CreatedBy, now, now).Error; err != nil {
		return fmt.Errorf("data: 初始化任务配额: %w", db.MapError(err))
	}
	result := tx.WithContext(ctx).Exec(`UPDATE data_tenant_usage
		SET active_task_count=active_task_count+1,updated_at=?,updated_by=?
		WHERE tenant_id=? AND active_task_count<?`, now, t.CreatedBy, t.TenantID, q.Max)
	if result.Error != nil {
		return fmt.Errorf("data: 增加任务计数: %w", db.MapError(result.Error))
	}
	if result.RowsAffected == 0 {
		return biz.ErrQuotaExceeded.WithMetadata("quota", "active_dlq_replay_tasks")
	}
	return nil
}

// OnTerminal 实现 lro 的事务内终态钩子，包含排队取消和清理者超时置失败。
func (q *Quota) OnTerminal(ctx context.Context, tx *gorm.DB, t *lro.Task, _ lro.State) error {
	result := tx.WithContext(ctx).Exec(`UPDATE data_tenant_usage
		SET active_task_count=active_task_count-1,updated_at=?,updated_by='system:data'
		WHERE tenant_id=? AND active_task_count>0`, q.Clock.Now().UTC(), t.TenantID)
	if result.Error != nil {
		return fmt.Errorf("data: 扣减任务计数: %w", db.MapError(result.Error))
	}
	if result.RowsAffected != 1 {
		return errorx.Internal(errorx.ReasonInternal, "重放任务的用量与活动任务不一致")
	}
	return nil
}
