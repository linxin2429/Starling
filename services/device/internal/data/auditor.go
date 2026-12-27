package data

import (
	"context"
	"fmt"

	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// Auditor 实现 biz.Auditor：经 pkg/audit 构造 AuditRecord 并在当前事务中写入 outbox（D17）。
type Auditor struct {
	d   *Data
	rec *audit.Recorder
	enc Encoder
}

var _ biz.Auditor = (*Auditor)(nil)

// NewAuditor 创建审计写入器；enc 把审计前后值（领域对象）转换为 API 表示。
func NewAuditor(d *Data, rec *audit.Recorder, enc Encoder) *Auditor {
	return &Auditor{d: d, rec: rec, enc: enc}
}

// Record 实现 biz.Auditor。
func (a *Auditor) Record(ctx context.Context, entries ...biz.AuditEntry) error {
	tx, err := a.d.tx(ctx)
	if err != nil {
		return err
	}
	for i := range entries {
		entry, err := a.entry(&entries[i])
		if err != nil {
			return err
		}
		if err := a.rec.Record(ctx, tx, entry); err != nil {
			return fmt.Errorf("写入审计 %s.%s: %w", entries[i].Entity, entries[i].Action, err)
		}
	}
	return nil
}

func (a *Auditor) entry(e *biz.AuditEntry) (audit.Entry, error) {
	oldValue, err := a.encode(e.Old)
	if err != nil {
		return audit.Entry{}, err
	}
	newValue, err := a.encode(e.New)
	if err != nil {
		return audit.Entry{}, err
	}
	out := audit.Entry{
		TenantID: e.TenantID.String(), Entity: e.Entity, Action: e.Action, ResourceType: e.ResourceType,
		ResourceName: e.ResourceName, Old: oldValue, New: newValue, ChangedFields: e.ChangedFields,
	}
	if e.ErrorReason != "" {
		out.Result, out.ErrorReason = eventv1.AuditRecord_RESULT_FAILED, e.ErrorReason
	}
	if e.Actor != nil {
		out.Actor = &audit.Actor{
			Type: e.Actor.Type, ID: e.Actor.ID, DisplayName: e.Actor.DisplayName, TenantID: e.Actor.TenantID,
			SessionID: e.Actor.SessionID,
		}
	}
	return out, nil
}

func (a *Auditor) encode(v any) (proto.Message, error) {
	if v == nil {
		return nil, nil //nolint:nilnil // 没有前值或后值
	}
	m, err := a.enc.Encode(v)
	if err != nil {
		return nil, fmt.Errorf("编码审计值 %T: %w", v, err)
	}
	return m, nil
}
