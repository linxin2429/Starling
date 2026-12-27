package biz

import (
	"context"
	"encoding/json/jsontext"
	"errors"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/listing"
)

// ScriptDeps 是解析脚本用例的依赖。
type ScriptDeps struct {
	Tx                           Transactor
	Products                     ProductRepo
	Scripts                      ScriptRepo
	TopicClasses                 TopicClassRepo
	Usage                        UsageRepo
	Runner                       ScriptRunner
	DraftLimiter, PublishLimiter RateLimiter
	Events                       EventPublisher
	Auditor                      Auditor
	IDs                          IDGenerator
	Metrics                      ScriptMetrics
	Quota                        Quota
}

// ScriptUsecase 实现脚本草稿与版本管理（设计第 5.7、6.7～6.9 节）。
type ScriptUsecase struct{ d ScriptDeps }

// NewScriptUsecase 构造脚本用例。
func NewScriptUsecase(d ScriptDeps) *ScriptUsecase { return &ScriptUsecase{d: d} }

// readDraft 在调用方的事务中先确认产品可见，再读草稿并校验 etag。调用方在使用已有源码前核对摘要，
// 只有用新内容完全覆盖时不校验旧草稿，以便修复损坏的数据。
func (uc *ScriptUsecase) readDraft(ctx context.Context, t DraftTarget, lock LockMode) (*Product, *ScriptDraft, error) {
	p, err := uc.d.Products.GetProduct(ctx, t.TenantID, t.ProductID, lock)
	if err != nil {
		return nil, nil, err
	}
	d, err := uc.d.Scripts.GetDraft(ctx, t.TenantID, t.ProductID)
	if err != nil {
		return nil, nil, err
	}
	if t.ExpectedRevision != 0 && d.Revision != t.ExpectedRevision {
		return nil, nil, ErrConflict
	}
	return p, d, nil
}

// markChanged 同时比对源码与摘要，最新版本损坏时允许用户原样重新发布。
func (uc *ScriptUsecase) markChanged(ctx context.Context, p *Product, d *ScriptDraft) error {
	if p.ScriptVersion == 0 || d.Source == "" {
		d.Changed = p.ScriptVersion != 0 || d.Source != ""
		return nil
	}
	v, err := uc.d.Scripts.GetVersionByNumber(ctx, p.TenantID, p.ID, p.ScriptVersion)
	if err != nil {
		return err
	}
	d.Changed = d.SourceSHA256 != v.SourceSHA256 || d.Source != v.Source
	return nil
}

type scriptReadMode int

const (
	scriptRead scriptReadMode = iota
	scriptRun
	scriptPublish
)

// snapshot 读取一致快照。只调试运行时不依赖任何已发布版本。
func (uc *ScriptUsecase) snapshot(ctx context.Context, t DraftTarget, mode scriptReadMode) (*ScriptDraft, error) {
	var out *ScriptDraft
	err := uc.d.Tx.InSnapshot(ctx, t.TenantID, func(ctx context.Context) error {
		p, d, err := uc.readDraft(ctx, t, LockNone)
		if err != nil {
			return err
		}
		if err := d.VerifySource(); err != nil {
			return err
		}
		out = d
		if mode != scriptRead && d.Source == "" {
			return emptySource(t.ProductID)
		}
		if mode == scriptRun {
			return nil
		}
		if err := uc.markChanged(ctx, p, d); err != nil {
			return err
		}
		if mode == scriptPublish && !d.Changed {
			return ErrProductScriptUnchanged.WithMetadata("version", strconv.FormatInt(p.ScriptVersion, 10))
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// GetDraft 返回脚本草稿及其与最新版本的差异标记。
func (uc *ScriptUsecase) GetDraft(ctx context.Context, tenantID, productID uuid.UUID) (*ScriptDraft, error) {
	return uc.snapshot(ctx, DraftTarget{TenantID: tenantID, ProductID: productID}, scriptRead)
}

// UpdateDraft 保存源码。source 为 nil 表示未提供，非 nil 的空串表示显式清空。
func (uc *ScriptUsecase) UpdateDraft(ctx context.Context, t DraftTarget, source *string) (*ScriptDraft, error) {
	if source != nil && (len(*source) > 131072 || !utf8.ValidString(*source) || strings.ContainsRune(*source, 0)) {
		return nil, InvalidField("script_draft.source", "源码须为不超过 131072 字节且不含 NUL 的 UTF-8 文本")
	}
	return uc.edit(ctx, t, "updated", func(_ context.Context, next *ScriptDraft) error {
		if source == nil {
			return next.VerifySource()
		}
		next.Source, next.SourceSHA256 = *source, ScriptDigest(*source)
		return nil
	})
}

// RevertDraft 用同一产品的已发布版本覆盖草稿并设置对应的 base_version。
func (uc *ScriptUsecase) RevertDraft(ctx context.Context, t DraftTarget, versionID uuid.UUID) (*ScriptDraft, error) {
	return uc.edit(ctx, t, "reverted", func(ctx context.Context, next *ScriptDraft) error {
		v, err := uc.d.Scripts.GetVersion(ctx, t.TenantID, t.ProductID, versionID)
		if err != nil {
			return err
		}
		if err := v.verifySource(); err != nil {
			return err
		}
		next.Source, next.SourceSHA256, next.BaseVersion = v.Source, v.SourceSHA256, v.Version
		return nil
	})
}

// edit 在同一把产品行锁下变更草稿，跳过没有实际变更的写入与审计，用量行最后更新。
func (uc *ScriptUsecase) edit(ctx context.Context, t DraftTarget, action string,
	change func(context.Context, *ScriptDraft) error,
) (*ScriptDraft, error) {
	if err := uc.d.DraftLimiter.Allow(ctx, t.TenantID); err != nil {
		return nil, err
	}
	var out *ScriptDraft
	err := uc.d.Tx.InTx(ctx, t.TenantID, func(ctx context.Context) error {
		p, cur, err := uc.readDraft(ctx, t, LockUpdate)
		if err != nil {
			return err
		}
		next := *cur
		if err := change(ctx, &next); err != nil {
			return err
		}
		if err := uc.markChanged(ctx, p, &next); err != nil {
			return err
		}
		if next.Source == cur.Source && next.SourceSHA256 == cur.SourceSHA256 && next.BaseVersion == cur.BaseVersion {
			out = &next
			return nil
		}
		out, err = uc.d.Scripts.SaveDraft(ctx, &next)
		if err != nil {
			return err
		}
		out.Changed = next.Changed
		if err := uc.d.Auditor.Record(ctx, AuditEntry{
			TenantID: t.TenantID, Entity: "script_draft", Action: action,
			ResourceType: ScriptDraftResourceType, ResourceName: ScriptDraftResourceName(t.ProductID),
			Old: cur.summary(), New: next.summary(),
		}); err != nil {
			return err
		}
		delta := int64(len(next.Source) - len(cur.Source))
		return uc.d.Usage.AdjustTSLBytes(ctx, t.TenantID, delta, uc.d.Quota.TSLBytesPerTenant)
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// GetVersion 返回指定脚本版本，核对摘要后才向北向调用者返回源码。
func (uc *ScriptUsecase) GetVersion(ctx context.Context, tenantID, productID, id uuid.UUID) (*ScriptVersion, error) {
	var v *ScriptVersion
	err := uc.d.Tx.InSnapshot(ctx, tenantID, func(ctx context.Context) error {
		if _, err := uc.d.Products.GetProduct(ctx, tenantID, productID, LockNone); err != nil {
			return err
		}
		var err error
		v, err = uc.d.Scripts.GetVersion(ctx, tenantID, productID, id)
		if err != nil {
			return err
		}
		return v.verifySource()
	})
	if err != nil {
		return nil, err
	}
	return v, nil
}

// ListVersions 列出指定产品的版本摘要。
func (uc *ScriptUsecase) ListVersions(ctx context.Context, tenantID, productID uuid.UUID, q listing.Query,
) ([]*ScriptVersion, error) {
	var out []*ScriptVersion
	err := uc.d.Tx.InSnapshot(ctx, tenantID, func(ctx context.Context) error {
		if _, err := uc.d.Products.GetProduct(ctx, tenantID, productID, LockNone); err != nil {
			return err
		}
		var err error
		out, err = uc.d.Scripts.ListVersions(ctx, tenantID, productID, q)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// RunDraft 在事务外执行已保存的草稿。写入审计后才返回包含调试输出的结果。
func (uc *ScriptUsecase) RunDraft(ctx context.Context, t DraftTarget, in ScriptInput) (*ScriptResult, error) {
	if err := uc.d.DraftLimiter.Allow(ctx, t.TenantID); err != nil {
		return nil, err
	}
	if in.Function == ScriptProtocolToRaw {
		val := jsontext.Value(in.Data)
		if val.Kind() != '{' || !val.IsValid() {
			return nil, InvalidField("data", "编码入口的输入须为 UTF-8 JSON 对象")
		}
	}
	d, err := uc.snapshot(ctx, t, scriptRun)
	if err != nil {
		return nil, err
	}
	result, err := uc.d.Runner.RunDraft(ctx, d, in)
	if err != nil {
		return nil, err
	}
	result.SourceSHA256 = d.SourceSHA256
	err = uc.d.Tx.InTx(ctx, t.TenantID, func(ctx context.Context) error {
		return uc.d.Auditor.Record(ctx, AuditEntry{
			TenantID: t.TenantID, Entity: "script_draft", Action: "executed",
			ResourceType: ScriptDraftResourceType, ResourceName: ScriptDraftResourceName(t.ProductID),
			New: ScriptRunAudit{SourceSHA256: d.SourceSHA256, Function: in.Function, Outcome: result.Outcome},
		})
	})
	if err != nil {
		return nil, ErrUnavailable.WithCause(err)
	}
	return result, nil
}

func emptySource(id uuid.UUID) error {
	return ErrProductScriptInvalid.WithMetadata("product_id", id.String(), "rule", "empty_source")
}

// ErrMissingScriptVersion 标识版本号已发布但版本行缺失的情况，供服务边界记录异常。
var ErrMissingScriptVersion = errors.New("已发布脚本的版本行缺失")

// ResolveProductScript 只检查产品可见性与已发布版本号。完整性核对交给 script-runner，
// 避免单个产品的配置损坏触发整个池的熔断（设计第 6.9 节）。
func (uc *InternalUsecase) ResolveProductScript(ctx context.Context, tenantID, productID uuid.UUID, version int64,
) (*ScriptVersion, error) {
	var out *ScriptVersion
	err := uc.d.Tx.InSnapshot(ctx, tenantID, func(ctx context.Context) error {
		current, err := uc.d.Scripts.CurrentVersion(ctx, tenantID, productID)
		if err != nil {
			return err
		}
		missing := ErrProductScriptNotFound.WithMetadata("product_id", productID.String(),
			"version", strconv.FormatInt(version, 10))
		if version < 1 || version > current {
			return missing
		}
		out, err = uc.d.Scripts.GetVersionByNumber(ctx, tenantID, productID, version)
		if errors.Is(err, ErrProductScriptNotFound) {
			return missing.WithCause(ErrMissingScriptVersion)
		}
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}
