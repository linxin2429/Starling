package pg

import (
	"context"
	"encoding/json/v2"
	"math"

	"github.com/google/uuid"
	"gorm.io/gorm"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/services/data/internal/biz/export"
)

func (e *Exports) auditTask(ctx context.Context, tx *gorm.DB, t *lro.Task, action, previous string) error {
	task, err := publicTask(t)
	if err != nil {
		return err
	}
	var meta exportParams
	if err := json.Unmarshal(t.Params, &meta); err != nil {
		return err
	}
	entry := audit.Entry{
		TenantID: t.TenantID.String(), Entity: "data_export_task", Action: action,
		ResourceType: "data.iot/DataExportTask", ResourceName: export.Collection + "/" + t.ID.String(),
	}
	summary := func(state string) *datav1.AnalyticsAuditSummary {
		return &datav1.AnalyticsAuditSummary{
			ResourceId: t.ID.String(), State: state, Revision: t.Step, ScopeDigest: meta.Digest,
			ItemCount: meta.Count,
		}
	}
	if previous != "" {
		entry.Old = summary(previous)
	}
	current := summary(task.State)
	if action == "finished" {
		actor := audit.SystemActor("data")
		entry.Actor = &actor
		if t.State == lro.StateFailed {
			current.Reason = task.Reason
			entry.Result = eventv1.AuditRecord_RESULT_FAILED
			entry.ErrorReason = task.Reason
		}
		if task.Result != nil {
			current.ItemCount = task.Result.Rows
		}
	}
	if action == "cancel_requested" && task.State == string(lro.StateRunning) {
		current.State = "cancel_requested"
	}
	entry.New = current
	return e.Audit.Record(ctx, tx, entry)
}

// OnTerminal 由共享 LRO 在终态事务内调用，活动计数恰好扣减一次。
func (e *Exports) OnTerminal(ctx context.Context, tx *gorm.DB, t *lro.Task, _ lro.State) error {
	if t.Kind != export.Kind {
		return lro.ErrInvalidTask
	}
	const q = `UPDATE data_tenant_usage SET active_export_count=active_export_count-1,
 updated_at=?,updated_by='system:data' WHERE tenant_id=? AND active_export_count>0`
	if err := aggregateCAS(tx.Exec(q, e.Clock.Now().UTC(), t.TenantID)); err != nil {
		return err
	}
	return e.auditTask(ctx, tx, t, "finished", "")
}

// AfterTerminal 仅访问已经提交的终态，按任务格式清理暂存并中止失败或取消的上传。
func (e *Exports) AfterTerminal(ctx context.Context, t *lro.Task, to lro.State) error {
	if t.Kind != export.Kind {
		return nil
	}
	task, err := publicTask(t)
	if err != nil {
		return err
	}
	if e.Observe != nil {
		result := string(to)
		if to == lro.StateFailed {
			switch errorx.Code(task.Code) {
			case errorx.CodeInternal, errorx.CodeUnavailable, errorx.CodeDeadlineExceeded, errorx.CodeUnknown:
				result = "failed_dependency"
			default:
				result = "failed_business"
			}
		}
		e.Observe(ctx, task.Format, result, task.Ended.Sub(t.CreatedAt))
	}
	file := export.File{Tenant: t.TenantID, Task: t.ID, Format: task.Format}
	return e.Service.Cleanup(ctx, file, t.Checkpoint, to == lro.StateSucceeded)
}

// DeleteExportSpecs 同步清除本次 DELETE RETURNING 中实际过期的导出任务业务快照。
func DeleteExportSpecs(ctx context.Context, tx *gorm.DB, tenant uuid.UUID, tasks []lro.ExpiredTask) error {
	ids := make([]uuid.UUID, 0, len(tasks))
	for _, t := range tasks {
		if t.Kind == export.Kind {
			ids = append(ids, t.ID)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	const q = `DELETE FROM data_export_spec WHERE tenant_id=? AND task_id=ANY(?)`
	return tx.WithContext(ctx).Exec(q, tenant, db.Array(ids)).Error
}

// AuditCleanup 共享清理器在平台租户记录两类任务合并后的批次摘要。
func (e *Exports) AuditCleanup(ctx context.Context, deleted, failed int) error {
	actor := audit.SystemActor("data")
	tenant := uuid.MustParse(audit.PlatformTenantID)
	return e.withTenant(ctx, tenant, func(tx *gorm.DB) error {
		return e.Audit.Record(ctx, tx, audit.Entry{
			TenantID: audit.PlatformTenantID, Entity: "data_task", Action: "cleaned",
			ResourceType: "data.iot/DataTask", ResourceName: "dataTasks", Actor: &actor,
			New: &datav1.TaskCleanupAuditSummary{
				DeletedCount: int32(min(max(deleted, 0), math.MaxInt32)),
				FailedCount:  int32(min(max(failed, 0), math.MaxInt32)),
			},
		})
	})
}
