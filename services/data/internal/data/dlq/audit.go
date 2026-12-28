package dlq

import (
	"context"
	"maps"
	"math"
	"slices"

	"gorm.io/gorm"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/services/data/internal/biz/dlq"
)

const (
	messageType = "data.iot/DlqMessage"
	taskType    = "data.iot/DlqReplayTask"
)

// Record 将查看、动作申请或动作失败写入独立事务。归属租户取死信上的合法租户。
func (r *Repository) Record(ctx context.Context, a dlq.Audit) error {
	m := a.Message
	e := audit.Entry{
		TenantID: m.Tenant, Entity: "dlq_message", Action: a.Action, ResourceType: messageType, ResourceName: m.Name(),
		New: &datav1.DlqMessageAuditSummary{
			Sequence: int64(min(m.Sequence, math.MaxInt64)), Consumer: string(m.Consumer),
			Mid: m.MID, EventType: m.EventType,
			OriginTenantId: m.Tenant, Subject: m.Subject, ReplayCount: a.ReplayCount, DiscardReason: a.DiscardReason,
		},
	}
	if a.Creator != nil {
		// 分步任务由后台执行，操作主体与事前审计使用同一快照。
		actor := audit.ActorFrom(a.Creator)
		e.Actor = &actor
		e.Method = datav1.DlqReplayTaskService_CreateDlqReplayTask_FullMethodName
		e.Permission = "data:dlqReplayTask:create"
	}
	if e.TenantID == "" {
		e.TenantID = audit.PlatformTenantID
	}
	if a.ErrorReason != "" {
		e.Result = eventv1.AuditRecord_RESULT_FAILED
		e.ErrorReason = a.ErrorReason
	}
	return r.transaction(ctx, func(ctx context.Context, tx *gorm.DB) error { return r.recorder.Record(ctx, tx, e) })
}

func (r *Repository) recordTask(ctx context.Context, tx *gorm.DB, action string, before, after *dlq.Task) error {
	resource, err := r.resource(after)
	if err != nil {
		return err
	}
	e := audit.Entry{
		TenantID: audit.PlatformTenantID, Entity: "dlq_replay_task", Action: action,
		ResourceType: taskType, ResourceName: dlq.TaskName(after.ID), New: resource,
	}
	if before != nil {
		e.Old, err = r.resource(before)
		if err != nil {
			return err
		}
	}
	return r.recorder.Record(ctx, tx, e)
}

// 下一步将执行的消息按原租户分组，操作者使用创建时保存的用户快照。
func (r *Repository) recordBatch(ctx context.Context, tx *gorm.DB, t *dlq.Task, step int64, p *dlq.Prepared) error {
	actor := audit.ActorFrom(&t.Params.Creator)
	for _, tenant := range slices.Sorted(maps.Keys(p.Audits)) {
		group := &datav1.DlqReplayBatchAuditSummary{Task: dlq.TaskName(t.ID), Step: step}
		for _, item := range p.Audits[tenant] {
			group.Items = append(group.Items, &datav1.DlqReplayAuditItem{
				Sequence: int64(min(item.Sequence, math.MaxInt64)), Mid: item.MID,
				Subject: item.Subject, ReplayCount: item.N,
			})
		}
		if err := r.recorder.Record(ctx, tx, audit.Entry{
			TenantID: tenant, Entity: "dlq_message", Action: "batch_replay_requested",
			Actor: &actor, ResourceType: messageType, ResourceName: "dlqMessages", New: group,
			Method:     datav1.DlqReplayTaskService_CreateDlqReplayTask_FullMethodName,
			Permission: "data:dlqReplayTask:create",
		}); err != nil {
			return err
		}
	}
	return nil
}

// AuditCleanup 在每次任务清理后按平台系统主体写入一次汇总。
func (r *Repository) AuditCleanup(ctx context.Context, deleted, failed int) error {
	actor := audit.SystemActor("data")
	return r.transaction(ctx, func(ctx context.Context, tx *gorm.DB) error {
		return r.recorder.Record(ctx, tx, audit.Entry{
			TenantID: audit.PlatformTenantID, Entity: "dlq_replay_task", Action: "cleaned",
			Actor: &actor, ResourceType: taskType, ResourceName: dlq.TaskCollection,
			New: &datav1.TaskCleanupAuditSummary{
				DeletedCount: int32(min(max(deleted, 0), math.MaxInt32)),
				FailedCount:  int32(min(max(failed, 0), math.MaxInt32)),
			},
		})
	})
}
