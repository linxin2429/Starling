package purge

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
)

func (c *Coordinator) caller(ctx context.Context, tenant string) (string, error) {
	p, ok := principal.From(ctx)
	if !ok || p.Type != principal.TypeService || c.stageOf(p.ID) == 0 {
		return "", errorx.PermissionDenied(errorx.ReasonPermissionDenied, "当前主体不是清理参与方")
	}
	if t, ok := db.TenantFrom(ctx); (ok && t != tenant) || (p.TenantID != "" && p.TenantID != tenant) {
		return "", db.ErrTenantMismatch
	}
	return p.ID, nil
}

func runNotFound() error {
	return errorx.NotFound(errorx.ReasonPurgeNotFound, "清理记录不存在")
}

// ResolvePurge 在同一快照下核实阶段、参与方及清理范围，禁止从消息中推断删除目标。
func (c *Coordinator) ResolvePurge(ctx context.Context, req *commonv1.ResolvePurgeRequest) (
	*commonv1.ResolvePurgeResponse, error,
) {
	name, err := c.caller(ctx, req.GetTenantId())
	if err != nil {
		return nil, err
	}
	if req == nil || protovalidate.Validate(req) != nil {
		return nil, errorx.InvalidArgument(errorx.ReasonInvalidArgument, "清理编号或租户无效")
	}
	var row struct {
		runRow
		ProductKey string
		Devices    []byte
		Receipt    string
	}
	err = c.opts.DB.InTx(db.WithTenant(ctx, req.TenantId), func(ctx context.Context) error {
		return c.opts.DB.Conn(ctx).Raw(`SELECT r.id,r.round,r.stage,r.state,r.request_time,r.product_id,
            r.product_key,array_to_json(r.device_ids) AS devices,COALESCE(p.state,'')
            FROM purge_run r LEFT JOIN purge_receipt p ON p.tenant_id=r.tenant_id AND p.purge_id=r.id
            AND p.round=r.round AND p.participant=? AND p.stage=?
            WHERE r.id=? AND r.tenant_id=? AND r.scope=?`,
			name, c.stageOf(name), req.PurgeId, req.TenantId, c.scopeName).
			Row().Scan(&row.ID, &row.Round, &row.Stage, &row.State, &row.RequestTime, &row.ProductID,
			&row.ProductKey, &row.Devices, &row.Receipt)
	}, db.ReadOnly())
	if err != nil {
		if isMissingRun(err) {
			return nil, runNotFound()
		}
		return nil, fmt.Errorf("purge: 核实清理范围: %w", err)
	}
	result := &commonv1.ResolvePurgeResponse{
		State: commonv1.ResolvePurgeResponse_STATE_WAITING, Scope: c.scope, Round: row.Round,
		RequestTime: timestamppb.New(row.RequestTime), ProductKey: row.ProductKey,
	}
	switch {
	case row.Receipt == "completed" || row.State == "completed":
		result.State = commonv1.ResolvePurgeResponse_STATE_COMPLETED
	case row.State == "running" && row.Stage == c.stageOf(name):
		if row.Receipt == "" {
			return nil, errorx.Internal(errorx.ReasonInternal, "清理阶段回执缺失")
		}
		result.State = commonv1.ResolvePurgeResponse_STATE_RUNNING
	}
	if row.ProductID != uuid.Nil {
		result.ProductId = row.ProductID.String()
	}
	if err = json.Unmarshal(row.Devices, &result.DeviceIds); err != nil {
		return nil, fmt.Errorf("purge: 设备批次损坏: %w", err)
	}
	if err = protovalidate.Validate(result); err != nil {
		return nil, fmt.Errorf("purge: 清理范围损坏: %w", err)
	}
	return result, nil
}

// ReportPurge 从认证主体确定参与方。完成状态不可被旧进度覆盖，迟到的旧轮次返回当前轮次。
func (c *Coordinator) ReportPurge(ctx context.Context, req *commonv1.ReportPurgeRequest) (
	*commonv1.ReportPurgeResponse, error,
) {
	name, err := c.caller(ctx, req.GetTenantId())
	if err != nil {
		return nil, err
	}
	if req == nil {
		return nil, errorx.InvalidArgument(errorx.ReasonInvalidArgument, "缺少回执")
	}
	if err = protovalidate.Validate(req); err != nil {
		return nil, errorx.InvalidArgument(errorx.ReasonInvalidArgument, "清理回执无效").WithCause(err)
	}
	if req.ZeroDeletionVerified && (c.scopeName != "tenant" || c.stageOf(name) > 2) {
		return nil, errorx.InvalidField("zero_deletion_verified", "仅租户前两个阶段可以提交零删除证明")
	}
	items, err := marshalItems(req)
	if err != nil {
		return nil, err
	}
	err = c.opts.DB.InTx(db.WithTenant(ctx, req.TenantId), func(ctx context.Context) error {
		r, err := c.lockRun(ctx, req.PurgeId, req.TenantId)
		if err != nil {
			return err
		}
		if req.Round != r.Round {
			return errorx.Aborted(errorx.ReasonPurgeRoundMismatch, "清理轮次不匹配").
				WithMetadata("round", strconv.Itoa(int(r.Round)))
		}
		return c.accept(ctx, &r, name, req, items)
	})
	if err != nil {
		return nil, err
	}
	return &commonv1.ReportPurgeResponse{}, nil
}

func marshalItems(req *commonv1.ReportPurgeRequest) (string, error) {
	if req.ZeroDeletionVerified {
		if req.State != commonv1.ReportPurgeRequest_STATE_COMPLETED {
			return "", errorx.InvalidField("state", "零删除证明必须随完成回执提交")
		}
		for _, item := range req.Items {
			if item.GetDeletedCount() != 0 {
				return "", errorx.InvalidField("items", "零删除证明与删除计数不符")
			}
		}
	}
	if len(req.Items) == 0 {
		return "[]", nil
	}
	items, err := json.Marshal(req.Items)
	if err != nil {
		return "", fmt.Errorf("purge: 序列化回执: %w", err)
	}
	return string(items), nil
}

func (c *Coordinator) accept(ctx context.Context, r *runRow, name string,
	req *commonv1.ReportPurgeRequest, items string,
) error {
	tx := c.opts.DB.Conn(ctx)
	var state string
	var validSize bool
	err := tx.Raw(`SELECT state,octet_length(?::jsonb::text)<=65536 FROM purge_receipt
        WHERE purge_id=? AND tenant_id=? AND round=? AND participant=? AND stage=?`,
		items, r.ID, r.TenantID, r.Round, name, c.stageOf(name)).Row().Scan(&state, &validSize)
	if isMissingRun(err) {
		return errorx.InvalidField("state", "尚未创建该参与方的回执")
	}
	if err != nil {
		return fmt.Errorf("purge: 读取回执: %w", err)
	}
	if state == "completed" {
		return nil
	}
	if !validSize {
		return errorx.InvalidField("items", "处置结果超过 64 KiB")
	}
	if r.State != "running" || r.Stage != c.stageOf(name) {
		return errorx.InvalidField("state", "当前阶段不能提交回执")
	}
	now := c.opts.Clock.Now()
	state = strings.ToLower(strings.TrimPrefix(req.State.String(), "STATE_"))
	err = tx.Exec(`UPDATE purge_receipt SET state=?,items=?::jsonb,error_reason=?,zero_deletion_verified=?,
        reported_at=?,completed_at=CASE WHEN ?='completed' THEN ?::timestamptz END
        WHERE purge_id=? AND tenant_id=? AND round=? AND participant=?`,
		state, items, req.ErrorReason, req.ZeroDeletionVerified, now, state, now, r.ID, r.TenantID, r.Round, name).Error
	if err != nil {
		return fmt.Errorf("purge: 更新回执: %w", err)
	}
	if err := c.recorder.Record(ctx, tx, audit.Entry{
		TenantID: r.TenantID.String(), Entity: "purge", Action: "reported",
		ResourceType: c.opts.Service + ".iot/Purge", ResourceName: "purges/" + r.ID.String(),
		New: req, Permission: c.opts.Service + ":purge:report",
	}); err != nil {
		return err
	}
	if state != "completed" {
		return nil
	}
	return c.advance(ctx, r, now, false)
}
