package biz

import (
	"context"
	"slices"
	"strings"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// Publish 先在只读快照检查草稿与 etag，在事务外调用一次 script-runner，再锁定产品复核并提交版本。
// 发布检查不依赖逐条状态，入口函数可拒绝空报文（设计第 6.7 节）。
func (uc *ScriptUsecase) Publish(ctx context.Context, t DraftTarget, description string) (_ *ScriptVersion, err error) {
	if strings.ContainsRune(description, 0) {
		return nil, InvalidField("description", "不能包含 NUL")
	}
	if err := uc.d.DraftLimiter.Allow(ctx, t.TenantID); err != nil {
		return nil, err
	}
	if err := uc.d.PublishLimiter.Allow(ctx, t.TenantID); err != nil {
		return nil, err
	}
	defer func() { uc.recordScriptPublish(err) }()
	checked, err := uc.snapshot(ctx, t, scriptPublish)
	if err != nil {
		return nil, err
	}
	functions, err := uc.checkScript(ctx, checked)
	if err != nil {
		return nil, err
	}
	t.ExpectedRevision = checked.Revision
	var out *ScriptVersion
	err = uc.d.Tx.InTx(ctx, t.TenantID, func(ctx context.Context) error {
		p, d, err := uc.readDraft(ctx, t, LockUpdate)
		if err != nil {
			return err
		}
		if d.SourceSHA256 != checked.SourceSHA256 || d.Source != checked.Source {
			return ErrConflict
		}
		if err := uc.checkRequirements(ctx, p, functions); err != nil {
			return err
		}
		if p.ScriptVersion >= int64(uc.d.Quota.ScriptVersionsPerProduct) {
			uc.d.Metrics.QuotaRejected(QuotaScriptVersionsPerProduct)
			return QuotaExceeded(QuotaScriptVersionsPerProduct)
		}
		out, err = uc.publishVersion(ctx, p, d, functions, description)
		return err
	})
	if err != nil {
		return nil, err
	}
	out.Source = ""
	return out, nil
}

func (uc *ScriptUsecase) checkScript(ctx context.Context, d *ScriptDraft) (_ []ScriptFunction, err error) {
	ctx, span := trace.SpanFromContext(ctx).TracerProvider().Tracer(tracerName).Start(ctx, "product.CheckScript")
	defer func() { endSpan(span, err) }()
	span.SetAttributes(attribute.Int("iot.script.source_bytes", len(d.Source)))
	result, err := uc.d.Runner.RunDraft(ctx, d, ScriptInput{Function: ScriptRawToProtocol})
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(result.Functions))
	for _, f := range result.Functions {
		names = append(names, f.String())
	}
	span.SetAttributes(attribute.StringSlice("iot.script.implemented_functions", names))
	if len(result.Functions) == 0 {
		return nil, ErrProductScriptInvalid.WithMetadata("product_id", d.ProductID.String(), "rule", "load_failed",
			"detail", result.ErrorMessage)
	}
	return result.Functions, nil
}

// checkRequirements 按产品行锁下的最新配置判断。只实现自定义 Topic 入口的脚本可用于 JSON 产品。
func (uc *ScriptUsecase) checkRequirements(ctx context.Context, p *Product, functions []ScriptFunction) error {
	if p.DataFormat == DataFormatRaw && !slices.Contains(functions, ScriptRawToProtocol) {
		return functionRequired(p, ScriptRawToProtocol, "data_format")
	}
	if slices.Contains(functions, ScriptTransformPayload) {
		return nil
	}
	classes, err := uc.d.TopicClasses.ListTopicClasses(ctx, p.TenantID, p.ID)
	if err != nil {
		return err
	}
	for _, c := range classes {
		if c.ScriptEnabled {
			return functionRequired(p, ScriptTransformPayload, "topic_class")
		}
	}
	return nil
}

func (uc *ScriptUsecase) publishVersion(ctx context.Context, p *Product, d *ScriptDraft, functions []ScriptFunction,
	description string,
) (*ScriptVersion, error) {
	v, err := uc.d.Scripts.InsertVersion(ctx, &ScriptVersion{
		ID: uc.d.IDs.New(), TenantID: p.TenantID, ProductID: p.ID, Version: p.ScriptVersion + 1,
		Source: d.Source, SourceSHA256: d.SourceSHA256, Description: description, Functions: functions,
	})
	if err != nil {
		return nil, err
	}
	next := *d
	next.BaseVersion = v.Version
	next.Changed = false
	if _, err = uc.d.Scripts.SaveDraft(ctx, &next); err != nil {
		return nil, err
	}
	updated, err := uc.d.Scripts.SetScriptVersion(ctx, p.TenantID, p.ID, v.Version)
	if err != nil {
		return nil, err
	}
	if err := uc.d.Events.Publish(ctx, Event{
		TenantID: p.TenantID, AggregateID: p.ID.String(), AggregateVersion: updated.Revision,
		Payload: ProductChanged{
			ProductKey: p.ProductKey, Revision: updated.Revision,
			Change: ChangeScriptPublished, ThingModelVersion: p.ThingModelVersion,
		},
	}); err != nil {
		return nil, err
	}
	if err := uc.d.Auditor.Record(ctx, AuditEntry{
		TenantID: p.TenantID, Entity: "script_version", Action: "published",
		ResourceType: ScriptVersionResourceType, ResourceName: ScriptVersionResourceName(p.ID, v.ID), New: v.summary(),
	}); err != nil {
		return nil, err
	}
	size := int64(len(v.Source))
	if err := uc.d.Usage.AdjustTSLBytes(ctx, p.TenantID, size, uc.d.Quota.TSLBytesPerTenant); err != nil {
		return nil, err
	}
	return v, nil
}

func (uc *ScriptUsecase) recordScriptPublish(err error) {
	var result string
	switch errorx.ReasonOf(err) {
	case "":
		result = PublishResultPublished
	case ErrProductScriptInvalid.Reason():
		result = PublishResultInvalid
	case ErrProductScriptUnchanged.Reason():
		result = PublishResultUnchanged
	case ErrConflict.Reason():
		result = PublishResultConflict
	case ErrQuotaExceeded.Reason():
		result = PublishResultQuotaExceeded
	case ErrUnavailable.Reason():
		result = PublishResultUnavailable
	default:
		return
	}
	uc.d.Metrics.ScriptPublished(result)
}
