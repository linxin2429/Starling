package biz

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strconv"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/protocol/tsl"
)

// 物模型用例（设计第 5.4、5.5、6.2、7.2 节）。写操作按 D6 的顺序加锁：先 FOR UPDATE 产品行，再读写草稿、版本与台账，
// 最后条件更新租户用量行；解析、校验与规划物模型的操作先按租户限流（D14），超出时不进入事务。

// tracerName 是物模型规划子 span 的 instrumentation scope（取包路径）。
const tracerName = "github.com/linxin2429/Starling/services/product/internal/biz"

// ThingModelDeps 是物模型用例的依赖。
type ThingModelDeps struct {
	Tx          Transactor
	Events      EventPublisher
	Auditor     Auditor
	Clock       Clock
	IDs         IDGenerator
	Products    ProductRepo
	ThingModels ThingModelRepo
	Usage       UsageRepo
	Schemas     StorageSchemaSizer
	// Compute 为解析、校验与规划物模型的操作的限流（草稿的更新、导入、回溯，试算与发布）；Publish 为发布另计的限流。
	Compute RateLimiter
	Publish RateLimiter
	Metrics ThingModelMetrics
	Quota   Quota
	// TextExtThreshold 为扩展阈值（tsl.text_ext_threshold，D10）。
	TextExtThreshold int
}

// ThingModelUsecase 实现 ThingModelService 的业务规则。
type ThingModelUsecase struct{ d ThingModelDeps }

// NewThingModelUsecase 创建物模型用例。
func NewThingModelUsecase(d ThingModelDeps) *ThingModelUsecase { return &ThingModelUsecase{d: d} }

// DraftTarget 标识要修改的草稿：租户、产品与期望的草稿 revision（0 表示不校验 etag）。
type DraftTarget struct {
	TenantID         uuid.UUID
	ProductID        uuid.UUID
	ExpectedRevision int64
}

// PublishThingModelInput 是 PublishThingModelDraft 的输入。
type PublishThingModelInput struct {
	DraftTarget
	Description string
	// AcknowledgeWarnings 确认收紧项。
	AcknowledgeWarnings bool
}

// GetDraft 读取草稿（含解析后的物模型与 changed）。
func (uc *ThingModelUsecase) GetDraft(ctx context.Context, tenantID, productID uuid.UUID) (*ThingModelDraft, error) {
	var out *ThingModelDraft
	err := uc.d.Tx.InSnapshot(ctx, tenantID, func(ctx context.Context) error {
		p, err := uc.d.Products.GetProduct(ctx, tenantID, productID, LockNone)
		if err != nil {
			return err
		}
		d, err := uc.d.ThingModels.GetDraft(ctx, tenantID, productID)
		if err != nil {
			return err
		}
		latest, err := uc.latest(ctx, p, false)
		if err != nil {
			return err
		}
		out = d
		d.Changed = latest == nil || latest.Doc.SHA256 != d.Doc.SHA256
		return nil
	})
	if err != nil {
		return nil, err
	}
	if out.Model, err = parseStored(out.Doc); err != nil {
		return nil, err
	}
	return out, nil
}

// UpdateDraft 以 m 整体替换草稿：保存时只做结构校验（Marshal 含 Validate），不合法返回 PRODUCT_TSL_INVALID。
// m 为 nil 表示请求中没有要更新的字段（省略 update_mask 且未提供物模型，API-31）：校验 etag 后返回当前草稿，不写库、不审计。
func (uc *ThingModelUsecase) UpdateDraft(ctx context.Context, t DraftTarget, m *tsl.Model) (*ThingModelDraft, error) {
	if err := uc.d.Compute.Allow(ctx, t.TenantID); err != nil {
		return nil, err
	}
	if m == nil {
		return uc.saveDraft(ctx, t, "updated", keepCurrent)
	}
	doc, err := canonical(m)
	if err != nil {
		return nil, err
	}
	return uc.saveDraft(ctx, t, "updated", fixedChange(doc, m))
}

// ImportDraft 以 TSL JSON 文档覆盖草稿：严格解析（未知字段、重复键、不支持的 schema 一律拒绝，PRODUCT_TSL_INVALID），
// 存储 Parse 后重新 Marshal 的规范字节，不做兼容性检查（发布时再检查）。
func (uc *ThingModelUsecase) ImportDraft(ctx context.Context, t DraftTarget, content []byte) (*ThingModelDraft, error) {
	if err := uc.d.Compute.Allow(ctx, t.TenantID); err != nil {
		return nil, err
	}
	m, err := tsl.Parse(content)
	if err != nil {
		return nil, ThingModelError(err)
	}
	doc, err := canonical(m)
	if err != nil {
		return nil, err
	}
	return uc.saveDraft(ctx, t, "imported", fixedChange(doc, m))
}

// RevertDraft 回溯：用已发布版本 versionID 的内容覆盖草稿，base_version 为该版本号（已发布版本不变）。
func (uc *ThingModelUsecase) RevertDraft(ctx context.Context, t DraftTarget, versionID uuid.UUID,
) (*ThingModelDraft, error) {
	if err := uc.d.Compute.Allow(ctx, t.TenantID); err != nil {
		return nil, err
	}
	return uc.saveDraft(ctx, t, "reverted", func(ctx context.Context, _ *ThingModelDraft) (draftChange, error) {
		v, err := uc.d.ThingModels.GetVersion(ctx, t.TenantID, t.ProductID, versionID)
		if err != nil {
			return draftChange{}, err
		}
		m, err := parseStored(v.Doc)
		if err != nil {
			return draftChange{}, err
		}
		return draftChange{doc: v.Doc, model: m, base: &v.Version}, nil
	})
}

// draftChange 是一次草稿写入的目标内容；base 为 nil 表示保持 base_version 不变。
type draftChange struct {
	doc   ThingModelDoc
	model *tsl.Model
	base  *int64
}

func fixedChange(doc ThingModelDoc, m *tsl.Model) func(context.Context, *ThingModelDraft) (draftChange, error) {
	return func(context.Context, *ThingModelDraft) (draftChange, error) {
		return draftChange{doc: doc, model: m}, nil
	}
}

// keepCurrent 以当前草稿内容为目标（内容与 base_version 不变，saveDraft 因此不写库）。
func keepCurrent(_ context.Context, cur *ThingModelDraft) (draftChange, error) {
	m, err := parseStored(cur.Doc)
	if err != nil {
		return draftChange{}, err
	}
	return draftChange{doc: cur.Doc, model: m}, nil
}

// canonical 返回模型的规范文档（Marshal 先执行结构校验）。
func canonical(m *tsl.Model) (ThingModelDoc, error) {
	doc, err := m.Marshal()
	if err != nil {
		return ThingModelDoc{}, ThingModelError(err)
	}
	return ThingModelDoc{Content: doc, SHA256: tsl.Digest(doc)}, nil
}

// saveDraft 在锁定产品行的事务内写草稿（D6）：校验 etag，内容与 base_version 都不变时返回当前草稿（不写库、不审计）；
// 否则覆盖草稿并审计，最后按新旧字节之差调整 tsl_bytes（超额返回 QUOTA_EXCEEDED）。resolve 在事务内由当前草稿取得目标内容。
func (uc *ThingModelUsecase) saveDraft(ctx context.Context, t DraftTarget, action string,
	resolve func(ctx context.Context, cur *ThingModelDraft) (draftChange, error),
) (*ThingModelDraft, error) {
	var out *ThingModelDraft
	err := uc.d.Tx.InTx(ctx, t.TenantID, func(ctx context.Context) error {
		p, cur, err := uc.lockDraft(ctx, t)
		if err != nil {
			return err
		}
		ch, err := resolve(ctx, cur)
		if err != nil {
			return err
		}
		latest, err := uc.latest(ctx, p, false)
		if err != nil {
			return err
		}
		next := *cur
		next.Doc, next.Model = ch.doc, ch.model
		if ch.base != nil {
			next.BaseVersion = *ch.base
		}
		if next.Doc.SHA256 != cur.Doc.SHA256 || next.BaseVersion != cur.BaseVersion {
			updated, err := uc.writeDraft(ctx, cur, &next, action)
			if err != nil {
				return err
			}
			delta := int64(len(next.Doc.Content) - len(cur.Doc.Content))
			if err := uc.d.Usage.AdjustTSLBytes(ctx, t.TenantID, delta, uc.d.Quota.TSLBytesPerTenant); err != nil {
				return err
			}
			next = *updated
		}
		next.Model = ch.model
		next.Changed = latest == nil || latest.Doc.SHA256 != next.Doc.SHA256
		out = &next
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// lockDraft 以 FOR UPDATE 锁定产品行后读取草稿并校验 etag。
func (uc *ThingModelUsecase) lockDraft(ctx context.Context, t DraftTarget) (*Product, *ThingModelDraft, error) {
	p, err := uc.d.Products.GetProduct(ctx, t.TenantID, t.ProductID, LockUpdate)
	if err != nil {
		return nil, nil, err
	}
	d, err := uc.d.ThingModels.GetDraft(ctx, t.TenantID, t.ProductID)
	if err != nil {
		return nil, nil, err
	}
	if t.ExpectedRevision != 0 && t.ExpectedRevision != d.Revision {
		return nil, nil, ErrConflict
	}
	return p, d, nil
}

// writeDraft 覆盖草稿并写审计（前后值为摘要，D16）。
func (uc *ThingModelUsecase) writeDraft(ctx context.Context, cur, next *ThingModelDraft, action string,
) (*ThingModelDraft, error) {
	old, err := parseStored(cur.Doc)
	if err != nil {
		return nil, err
	}
	updated, err := uc.d.ThingModels.UpdateDraft(ctx, next)
	if err != nil {
		return nil, err
	}
	err = uc.d.Auditor.Record(ctx, AuditEntry{
		TenantID: cur.TenantID, Entity: auditEntityDraft, Action: action,
		ResourceType: ThingModelDraftResourceType, ResourceName: ThingModelDraftResourceName(cur.ProductID),
		Old: ThingModelAudit{Model: old, SHA256: cur.Doc.SHA256, Version: cur.BaseVersion},
		New: ThingModelAudit{Model: next.Model, SHA256: next.Doc.SHA256, Version: next.BaseVersion},
	})
	if err != nil {
		return nil, err
	}
	return updated, nil
}

// latest 返回产品的最新已发布版本（尚未发布时为 nil）。产品记录的版本号在版本表中缺失说明数据不一致（INTERNAL）。
func (uc *ThingModelUsecase) latest(ctx context.Context, p *Product, withContent bool) (*ThingModelVersion, error) {
	if p.ThingModelVersion == 0 {
		return nil, nil
	}
	v, err := uc.d.ThingModels.GetVersionByNumber(ctx, p.TenantID, p.ID, p.ThingModelVersion, withContent)
	if errors.Is(err, ErrThingModelVersionNotFound) {
		return nil, errorx.Internal(errorx.ReasonInternal, "产品的最新物模型版本缺失").WithCause(err).
			WithMetadata("product_id", p.ID.String(), "version", strconv.FormatInt(p.ThingModelVersion, 10))
	}
	return v, err
}

// parseStored 以宽容解析读取 product 产出的规范文档：含本副本不认识的内容（较新副本写入）时返回 UNAVAILABLE，
// 滚动升级期间重试会落到新副本（第 5.5 节）；其他失败说明数据损坏（INTERNAL）。
func parseStored(doc ThingModelDoc) (*tsl.Model, error) {
	m, err := tsl.ParseCanonical(doc.Content)
	switch {
	case err == nil:
		return m, nil
	case errors.Is(err, tsl.ErrUnsupported):
		return nil, ErrUnavailable.WithCause(err)
	default:
		return nil, errorx.Internal(errorx.ReasonInternal, "存储的物模型文档无法解析").WithCause(err)
	}
}

// publishBasis 是试算与发布在同一产品快照上读取的输入。
type publishBasis struct {
	product *Product
	draft   *ThingModelDraft
	ledger  *tsl.Ledger
	// latest 为最新已发布版本（含文档），尚未发布时为 nil。
	latest *ThingModelVersion
}

// changed 判断草稿内容是否与最新已发布版本不同。
func (b *publishBasis) changed() bool {
	return b.latest == nil || b.latest.Doc.SHA256 != b.draft.Doc.SHA256
}

// loadBasis 读取产品（lock 为产品行的锁模式）、草稿、台账与最新版本，并校验草稿 etag（expected 为 0 表示不校验）。
// 台账版本与产品记录的版本号不一致说明数据损坏（INTERNAL）。
func (uc *ThingModelUsecase) loadBasis(ctx context.Context, t DraftTarget, lock LockMode) (*publishBasis, error) {
	p, err := uc.d.Products.GetProduct(ctx, t.TenantID, t.ProductID, lock)
	if err != nil {
		return nil, err
	}
	d, err := uc.d.ThingModels.GetDraft(ctx, t.TenantID, t.ProductID)
	if err != nil {
		return nil, err
	}
	if t.ExpectedRevision != 0 && t.ExpectedRevision != d.Revision {
		return nil, ErrConflict
	}
	l, err := uc.d.ThingModels.GetLedger(ctx, t.TenantID, t.ProductID)
	if err != nil {
		return nil, err
	}
	if l.Version() != p.ThingModelVersion {
		return nil, errorx.Internal(errorx.ReasonInternal, "发布台账与产品的物模型版本不一致").WithMetadata(
			"product_id", p.ID.String(), "ledger_version", strconv.FormatInt(l.Version(), 10),
			"version", strconv.FormatInt(p.ThingModelVersion, 10))
	}
	latest, err := uc.latest(ctx, p, true)
	if err != nil {
		return nil, err
	}
	return &publishBasis{product: p, draft: d, ledger: l, latest: latest}, nil
}

// plan 解析草稿与最新版本并执行 Ledger.Plan（子 span product.PlanThingModel，设计第 15 节）。
// 这里的失败（存储内容损坏或不认识、规划参数不合法）都不是预期内的业务失败，span 标为 Error（OBS-42）；
// 规则与预算的问题由调用方根据返回的 Plan 判定，不在这里出错。
func (uc *ThingModelUsecase) plan(ctx context.Context, b *publishBasis) (_ *tsl.Model, _ *tsl.Plan, err error) {
	// 规划是纯计算，子 span 的 context 不再向下传递；tracer 取自父 span 的提供者（不使用全局状态）
	_, span := trace.SpanFromContext(ctx).TracerProvider().Tracer(tracerName).Start(ctx, "product.PlanThingModel")
	defer func() { endSpan(span, err) }()
	m, err := parseStored(b.draft.Doc)
	if err != nil {
		return nil, nil, err
	}
	opts := tsl.PlanOptions{TextExtThreshold: uc.d.TextExtThreshold}
	if b.latest != nil {
		if opts.Previous, err = parseStored(b.latest.Doc); err != nil {
			return nil, nil, err
		}
	}
	p, err := b.ledger.Plan(m, opts)
	if err != nil {
		return nil, nil, errorx.Internal(errorx.ReasonInternal, "物模型发布规划参数不合法").WithCause(err)
	}
	span.SetAttributes(attribute.Int("iot.tsl.elements", elementCount(m)),
		attribute.Int("iot.tsl.added_columns", len(p.Added)), attribute.Int("iot.tsl.row_bytes", p.RowBytes))
	return m, p, nil
}

// endSpan 结束 span；err 非空时记录状态码与 reason 并把 span 标为 Error（与 server 的 RPC span 同一组属性）。
func endSpan(span trace.Span, err error) {
	defer span.End()
	if err == nil {
		return
	}
	reason := errorx.ReasonOf(err)
	span.SetAttributes(attribute.Int("rpc.grpc.status_code", int(errorx.CodeOf(err))),
		attribute.String("iot.reason", reason))
	span.RecordError(err)
	span.SetStatus(codes.Error, reason)
}

// elementCount 返回模型的要素数（全部模块的属性、事件、服务与模块本身）。
func elementCount(m *tsl.Model) int {
	n := len(m.Properties) + len(m.Events) + len(m.Services) + len(m.Modules)
	for i := range m.Modules {
		n += len(m.Modules[i].Properties) + len(m.Modules[i].Events) + len(m.Modules[i].Services)
	}
	return n
}

// Check 试算草稿的发布结果（不写库，第 6.2 节）：规则与预算的判定与发布一致，不含 etag、配额与发布频率检查。
func (uc *ThingModelUsecase) Check(ctx context.Context, tenantID, productID uuid.UUID) (*ThingModelCheck, error) {
	if err := uc.d.Compute.Allow(ctx, tenantID); err != nil {
		return nil, err
	}
	var b *publishBasis
	err := uc.d.Tx.InSnapshot(ctx, tenantID, func(ctx context.Context) error {
		var err error
		b, err = uc.loadBasis(ctx, DraftTarget{TenantID: tenantID, ProductID: productID}, LockNone)
		return err
	})
	if err != nil {
		return nil, err
	}
	_, p, err := uc.plan(ctx, b)
	if err != nil {
		return nil, err
	}
	return checkResult(b, p), nil
}

// checkResult 汇总试算结果：问题按路径排序（同一路径保持原有顺序），最多 tsl.MaxIssues 条。
func checkResult(b *publishBasis, p *tsl.Plan) *ThingModelCheck {
	issues := slices.Clone(p.Issues)
	slices.SortStableFunc(issues, func(a, c tsl.Issue) int { return cmp.Compare(a.Path, c.Path) })
	out := &ThingModelCheck{
		BaseVersion: b.ledger.Version(), RowBytes: p.RowBytes, ColumnCount: p.ColumnCount,
		AddedColumns: len(p.Added), WidenedColumns: len(p.Widened),
		Publishable: len(p.Errors()) == 0 && b.changed(),
	}
	if len(issues) > tsl.MaxIssues {
		issues, out.Truncated = issues[:tsl.MaxIssues], true
	}
	out.Issues = issues
	next := p.Next
	if next == nil {
		next = b.ledger
	}
	out.ExtPropertyCount, out.LedgerBytes = len(next.ExtProperties()), next.EncodedBytes()
	return out
}

// Publish 发布草稿（第 6.2 节）：生成版本号加 1 的不可变版本，在同一事务内更新台账、草稿 base_version、产品
// thing_model_version 与 revision，发布 tsl.published 与 product.changed 并写审计，最后按版本文档与存储 schema 的
// 字节计费。
func (uc *ThingModelUsecase) Publish(ctx context.Context, in PublishThingModelInput) (*ThingModelVersion, error) {
	if err := uc.d.Compute.Allow(ctx, in.TenantID); err != nil {
		return nil, err
	}
	if err := uc.d.Publish.Allow(ctx, in.TenantID); err != nil {
		return nil, err
	}
	start := uc.d.Clock.Now()
	var (
		out  *ThingModelVersion
		plan *tsl.Plan
	)
	err := uc.d.Tx.InTx(ctx, in.TenantID, func(ctx context.Context) error {
		var err error
		out, plan, err = uc.publishLocked(ctx, in)
		return err
	})
	uc.recordPublish(ctx, err, uc.d.Clock.Now().Sub(start), plan)
	if err != nil {
		return nil, err
	}
	return out, nil
}

// publishLocked 在事务内执行发布：锁定产品行，判定内容未变、规则与预算、收紧项确认与版本数配额，再写入。
func (uc *ThingModelUsecase) publishLocked(ctx context.Context, in PublishThingModelInput,
) (*ThingModelVersion, *tsl.Plan, error) {
	b, err := uc.loadBasis(ctx, in.DraftTarget, LockUpdate)
	if err != nil {
		return nil, nil, err
	}
	if !b.changed() {
		return nil, nil, ErrThingModelUnchanged.WithMetadata("version", strconv.FormatInt(b.latest.Version, 10))
	}
	m, p, err := uc.plan(ctx, b)
	if err != nil {
		return nil, nil, err
	}
	if err := PlanError(p, b.ledger.Version()); err != nil {
		return nil, nil, err
	}
	if w := p.Warnings(); len(w) > 0 && !in.AcknowledgeWarnings {
		return nil, nil, ErrThingModelWarningsNotAcked.WithMetadata("count", strconv.Itoa(len(w)))
	}
	if b.product.ThingModelVersion >= int64(uc.d.Quota.ThingModelVersionsPerProduct) {
		uc.d.Metrics.QuotaRejected(QuotaThingModelVersionsPerProduct)
		return nil, nil, QuotaExceeded(QuotaThingModelVersionsPerProduct)
	}
	v, err := uc.writeVersion(ctx, b, p, m, in.Description)
	if err != nil {
		return nil, nil, err
	}
	return v, p, nil
}

// writeVersion 写入版本、台账、草稿 base_version 与产品版本号，发布事件并写审计，最后计费（D6：用量行最后）。
// m 为草稿解析后的模型（版本的 Model 与审计摘要）。
func (uc *ThingModelUsecase) writeVersion(ctx context.Context, b *publishBasis, p *tsl.Plan, m *tsl.Model,
	description string,
) (*ThingModelVersion, error) {
	tenantID, productID, version := b.product.TenantID, b.product.ID, p.Next.Version()
	charged := int64(len(b.draft.Doc.Content) + uc.d.Schemas.StorageSchemaBytes(p.Next))
	v, err := uc.d.ThingModels.InsertVersion(ctx, &ThingModelVersion{
		ID: uc.d.IDs.New(), TenantID: tenantID, ProductID: productID, Version: version, Doc: b.draft.Doc,
		Description: description, RowBytes: p.RowBytes, ColumnCount: p.ColumnCount, ChargedBytes: charged,
	})
	if err != nil {
		return nil, err
	}
	v.Model = m
	if err := uc.d.ThingModels.SaveLedger(ctx, tenantID, productID, p.Next); err != nil {
		return nil, err
	}
	draft := *b.draft
	draft.BaseVersion = version
	if _, err := uc.d.ThingModels.UpdateDraft(ctx, &draft); err != nil {
		return nil, err
	}
	updated, err := uc.d.ThingModels.SetThingModelVersion(ctx, tenantID, productID, version)
	if err != nil {
		return nil, err
	}
	if err := uc.published(ctx, updated, v, p.Next); err != nil {
		return nil, err
	}
	if err := uc.d.Usage.AdjustTSLBytes(ctx, tenantID, charged, uc.d.Quota.TSLBytesPerTenant); err != nil {
		return nil, err
	}
	return v, nil
}

// published 发布 tsl.published 与 product.changed（THING_MODEL_PUBLISHED），并写版本的发布审计（摘要取自 v.Model）。
func (uc *ThingModelUsecase) published(ctx context.Context, p *Product, v *ThingModelVersion, next *tsl.Ledger,
) error {
	err := uc.d.Events.Publish(ctx,
		Event{
			TenantID: p.TenantID, AggregateID: p.ID.String(), AggregateVersion: v.Version,
			Payload: TslPublished{
				ProductKey: p.ProductKey, Version: v.Version, ContentSHA256: v.Doc.SHA256, PublishTime: v.CreatedAt,
				Ledger: next,
			},
		},
		Event{
			TenantID: p.TenantID, AggregateID: p.ID.String(), AggregateVersion: p.Revision,
			Payload: ProductChanged{
				ProductKey: p.ProductKey, Revision: p.Revision, Change: ChangeThingModelPublished,
				ThingModelVersion: p.ThingModelVersion,
			},
		},
	)
	if err != nil {
		return err
	}
	return uc.d.Auditor.Record(ctx, AuditEntry{
		TenantID: p.TenantID, Entity: auditEntityVersion, Action: "published",
		ResourceType: ThingModelVersionResourceType, ResourceName: ThingModelVersionResourceName(p.ID, v.ID),
		New: ThingModelAudit{Model: v.Model, SHA256: v.Doc.SHA256, Version: v.Version},
	})
}

// publishResults 把发布失败的错误原因映射为 iot_product_tsl_publishes_total 的 result。
var publishResults = map[string]string{
	ErrThingModelInvalid.Reason():          PublishResultInvalid,
	ErrThingModelIncompatible.Reason():     PublishResultIncompatible,
	ErrThingModelBudgetExceeded.Reason():   PublishResultBudgetExceeded,
	ErrThingModelWarningsNotAcked.Reason(): PublishResultWarningsNotAck,
	ErrThingModelUnchanged.Reason():        PublishResultUnchanged,
	ErrConflict.Reason():                   PublishResultConflict,
	ErrQuotaExceeded.Reason():              PublishResultQuotaExceeded,
}

// recordPublish 记录发布事务耗时、结果与发布后的预算余量；不在结果标签内的失败（产品不存在、依赖故障等）只记耗时。
func (uc *ThingModelUsecase) recordPublish(ctx context.Context, err error, d time.Duration, p *tsl.Plan) {
	uc.d.Metrics.TSLPublishDuration(ctx, d)
	if err == nil {
		uc.d.Metrics.TSLPublished(PublishResultPublished)
		uc.d.Metrics.TSLRowBudget(float64(p.RowBytes) / float64(tsl.RowBudgetBytes))
		return
	}
	if r, ok := publishResults[errorx.ReasonOf(err)]; ok {
		uc.d.Metrics.TSLPublished(r)
	}
}

// GetVersion 读取已发布版本（含解析后的物模型）。
func (uc *ThingModelUsecase) GetVersion(ctx context.Context, tenantID, productID, versionID uuid.UUID,
) (*ThingModelVersion, error) {
	v, err := uc.ExportVersion(ctx, tenantID, productID, versionID)
	if err != nil {
		return nil, err
	}
	if v.Model, err = parseStored(v.Doc); err != nil {
		return nil, err
	}
	return v, nil
}

// ExportVersion 返回已发布版本存储的规范字节与摘要（原样返回，读出时已核对摘要，第 5.5 节）。
func (uc *ThingModelUsecase) ExportVersion(ctx context.Context, tenantID, productID, versionID uuid.UUID,
) (*ThingModelVersion, error) {
	var out *ThingModelVersion
	err := uc.d.Tx.InSnapshot(ctx, tenantID, func(ctx context.Context) error {
		if _, err := uc.d.Products.GetProduct(ctx, tenantID, productID, LockNone); err != nil {
			return err
		}
		v, err := uc.d.ThingModels.GetVersion(ctx, tenantID, productID, versionID)
		out = v
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// ListVersions 按版本号降序列出已发布版本（不含物模型内容）。
func (uc *ThingModelUsecase) ListVersions(ctx context.Context, tenantID, productID uuid.UUID, q listing.Query,
) ([]*ThingModelVersion, error) {
	var out []*ThingModelVersion
	err := uc.d.Tx.InSnapshot(ctx, tenantID, func(ctx context.Context) error {
		if _, err := uc.d.Products.GetProduct(ctx, tenantID, productID, LockNone); err != nil {
			return err
		}
		var err error
		out, err = uc.d.ThingModels.ListVersions(ctx, tenantID, productID, q)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}
