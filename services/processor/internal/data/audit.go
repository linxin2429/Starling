package data

import (
	"context"
	"errors"
	"fmt"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	processorv1 "github.com/linxin2429/Starling/api/gen/go/iot/processor/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

// OverrideAudit 同步发布脚本人工干预请求及实际结果（ADR-0043）。
type OverrideAudit struct {
	recorder *audit.DirectRecorder
	encode   func(biz.Override) *processorv1.ProcessorScriptCircuit
}

// NewOverrideAudit 创建干预审计适配器，编码函数与 RPC 共用。
func NewOverrideAudit(pub *mq.Publisher, clk clock.Clock, encode func(biz.Override) *processorv1.ProcessorScriptCircuit,
) (*OverrideAudit, error) {
	if encode == nil {
		return nil, errors.New("processor: 缺少干预审计值编码器")
	}
	recorder, err := audit.NewDirectRecorder("processor", pub, audit.WithClock(clk))
	if err != nil {
		return nil, fmt.Errorf("processor: 创建干预审计: %w", err)
	}
	return &OverrideAudit{recorder: recorder, encode: encode}, nil
}

// Record 写入一条已请求、成功或失败的同步审计，操作者与请求 ID 从 ctx 取得。
func (a *OverrideAudit) Record(ctx context.Context, change biz.OverrideAudit) error {
	entry := audit.Entry{
		TenantID: change.TenantID.String(), Entity: "script_circuit", Action: change.Action,
		ResourceName: change.Name(), ResourceType: "processor.iot/ProcessorScriptCircuit",
	}
	if change.Before != nil {
		entry.Old = a.encode(*change.Before)
	}
	if change.After != nil {
		entry.New = a.encode(*change.After)
	}
	if change.ErrorReason != "" {
		entry.Result = eventv1.AuditRecord_RESULT_FAILED
		entry.ErrorReason = change.ErrorReason
	}
	return a.recorder.Publish(ctx, entry)
}
