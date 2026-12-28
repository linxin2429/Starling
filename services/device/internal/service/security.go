package service

import (
	"context"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// ReportSecurityWindow 仅允许 connector 提交按可信租户封桶的不可变计数。
func (s *InternalService) ReportSecurityWindow(ctx context.Context, req *devicev1.ReportSecurityWindowRequest) (
	*devicev1.ReportSecurityWindowResponse, error,
) {
	tenant, err := scopeTenant(ctx, "connector", req.GetTenantId())
	if err != nil {
		return nil, err
	}
	boot, err := uuid.Parse(req.GetBootId())
	if err != nil {
		return nil, biz.InvalidField("boot_id", "须为 UUID")
	}
	id, err := uuid.Parse(req.GetRequestId())
	if err != nil {
		return nil, biz.InvalidField("request_id", "须为 UUIDv4")
	}
	if !req.GetWindowStart().IsValid() || !req.GetWindowEnd().IsValid() {
		return nil, biz.InvalidField("window_start", "须指定合法窗口")
	}
	duplicate, err := s.rules.Security.Report(ctx, biz.SecurityWindow{
		TenantID: tenant, BootID: boot, RequestID: id,
		Start: req.GetWindowStart().AsTime(), End: req.GetWindowEnd().AsTime(),
		AuthFailures: req.GetAuthFailures(), ShortSessions: req.GetShortSessions(), Complete: req.GetComplete(),
		Retired: req.GetRetired(),
	})
	if err != nil {
		return nil, err
	}
	return &devicev1.ReportSecurityWindowResponse{Duplicate: duplicate}, nil
}

// RegisterSecurityAudit 注册每轮采样、清理的脱敏汇总，不包含实例与租户明细。
func RegisterSecurityAudit(c *aip.Codec) {
	aip.Register(c, func(v *biz.SecurityAudit) (proto.Message, error) {
		return structpb.NewStruct(map[string]any{
			"scope": "device_security_and_retention", "started_at": v.Started.Format(time.RFC3339Nano),
			"finished_at": v.Finished.Format(time.RFC3339Nano), "window_end": v.WindowEnd.Format(time.RFC3339Nano),
			"tenants": v.Tenants, "failed": v.Failed, "samples": v.Samples, "deleted": v.Deleted,
		})
	})
}
