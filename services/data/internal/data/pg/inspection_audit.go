package pg

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/structpb"
	"gorm.io/gorm"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz/inspection"
)

// 保留原主体、资源名和摘要字段。只附加轮次边界，不将分页键、租户、授权或依赖错误写入平台审计。
func (c *Control) recordInspection(ctx context.Context, tx *gorm.DB, entity, action, resource string,
	values map[string]any, cause error,
) error {
	values["instance"] = c.Instance
	values["state"] = action
	actor := audit.SystemActor("data")
	entry := audit.Entry{
		TenantID: audit.PlatformTenantID, Entity: entity, Action: action, Actor: &actor,
		ResourceType: "data.iot/AnalyticsOperation", ResourceName: "analyticsOperations/" + resource,
	}
	if cause != nil {
		values["state"] = "failed"
		entry.Result = eventv1.AuditRecord_RESULT_FAILED
		entry.ErrorReason = inspectionReason(cause)
		values["reason"] = entry.ErrorReason
	}
	summary, err := structpb.NewStruct(values)
	if err != nil {
		return err
	}
	entry.New = summary
	return c.Audit.Record(ctx, tx, entry)
}

func inspectionReason(cause error) string {
	switch {
	case errors.Is(cause, ErrScanLeaseLost):
		return "DATA_INSPECTION_LEASE_LOST"
	case errors.Is(cause, context.Canceled):
		return errorx.ReasonCanceled
	case errors.Is(cause, context.DeadlineExceeded):
		return errorx.ReasonTimeout
	default:
		return "DATA_INSPECTION_FAILED"
	}
}

func (c *Control) dailyAudit(ctx context.Context, tx *gorm.DB, l inspection.Lease, action string,
	n int64, cause error,
) error {
	values := map[string]any{
		"resource_id": l.ID.String(), "item_count": strconv.FormatInt(n, 10),
		"plan_day": l.PlanDay.UTC().Format(time.DateOnly), "revision": strconv.FormatInt(l.Version, 10),
	}
	if !l.StartedAt.IsZero() {
		values["started_at"] = l.StartedAt.UTC().Format(time.RFC3339Nano)
	}
	return c.recordInspection(ctx, tx, "data_orphan_check", action, l.ID.String(), values, cause)
}

// FailInspection 只补充未完成页的处理结果，不释放租约、不修改游标和已提交的发现数。
func (c *Control) FailInspection(ctx context.Context, l inspection.Lease, cause error) error {
	return c.withTenant(ctx, uuid.MustParse(audit.PlatformTenantID), func(tx *gorm.DB) error {
		return c.dailyAudit(ctx, tx, l, "failed", 0, cause)
	})
}

// 概览沿用一次全量核对一条审计。失败时仅保留已处理的租户数，不报送部分统计结果。
func (c *Control) overviewAudit(ctx context.Context, start time.Time, total Overview, cause error) error {
	values := map[string]any{
		"resource_id": idgen.NewString(), "item_count": strconv.FormatInt(total.Tenants, 10),
		"started_at": start.Format(time.RFC3339Nano), "finished_at": total.CompletedAt.Format(time.RFC3339Nano),
	}
	work, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	return c.withTenant(work, uuid.MustParse(audit.PlatformTenantID), func(tx *gorm.DB) error {
		return c.recordInspection(work, tx, "data_coverage", "scanned", "data_coverage", values, cause)
	})
}
