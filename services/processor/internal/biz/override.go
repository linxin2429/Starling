package biz

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/pkg/principal"
)

const (
	// MaxOverrides 是全部租户合计的控制表条数上限。
	MaxOverrides = 1000
	// ResetRetention 是人工重置记录的保留时长。打开记录不设失效时间。
	ResetRetention           = 7 * 24 * time.Hour
	overrideStoreTimeout     = 500 * time.Millisecond
	overrideAuditTimeout     = time.Second
	overridePreflightTimeout = 3 * time.Second
)

var (
	// ErrOverrideProductNotFound 同时表示产品已删除或不属于目标租户。
	ErrOverrideProductNotFound = errorx.NotFound("PROCESSOR_PRODUCT_NOT_FOUND", "产品不存在")
	// ErrOverrideVersionMismatch 要求运维人员核对当前脚本，避免误操作其他版本。
	ErrOverrideVersionMismatch = errorx.FailedPrecondition("PROCESSOR_SCRIPT_VERSION_MISMATCH",
		"脚本版本不是当前已发布的版本，请重新读取后再操作")
	// ErrOverrideQuota 表示清理后仍没有新增干预记录的名额。
	ErrOverrideQuota = errorx.ResourceExhausted(errorx.ReasonQuotaExceeded, "人工干预记录已达上限").
				WithMetadata("quota", "script_circuit_overrides")
	// ErrOverrideUnavailable 表示未执行本次操作。
	ErrOverrideUnavailable = errorx.Unavailable(errorx.ReasonUnavailable, "服务暂不可用，请稍后重试")
	// ErrOverrideUnknown 表示已经提交写入，但无法确认结果。
	ErrOverrideUnknown = errorx.DeadlineExceeded(errorx.ReasonTimeout, "操作结果未知，请先读取人工干预记录")
)

// OverrideKey 为每个租户中的每个产品标识唯一一条人工干预记录。
type OverrideKey struct {
	TenantID, ProductID uuid.UUID
}

// Name 返回干预记录的 API 资源名。
func (k OverrideKey) Name() string {
	return "products/" + k.ProductID.String() + "/processorScriptCircuit"
}

// OverrideAction 是运维人员请求的干预方式。
type OverrideAction string

const (
	// OverrideOpen 持续阻止调用指定脚本。
	OverrideOpen OverrideAction = "open"
	// OverrideReset 清除指定脚本的人工与自动熔断状态。
	OverrideReset OverrideAction = "reset"
)

// Override 是最后一次人工干预，Action 为空表示没有记录。
type Override struct {
	OverrideKey
	Action        OverrideAction
	ScriptVersion int64
	UserID        uuid.UUID
	Sequence      int64
	UpdateTime    time.Time
}

func (o Override) expired(now time.Time) bool {
	return o.Action == OverrideReset && !o.UpdateTime.Add(ResetRetention).After(now)
}

// OverrideStore 是按租户与产品存取的干预表。List 仅用于各副本同步及容量达到上限时清理。
type OverrideStore interface {
	// Lookup 返回某个产品的记录与控制表总条数。
	Lookup(ctx context.Context, key OverrideKey) (Override, int, error)
	List(ctx context.Context) ([]Override, error)
	// Prune 只删除内容仍匹配的失效打开记录，并回收过期的重置记录，返回剩余条数。
	Prune(ctx context.Context, stale []Override) (int, error)
	// Write 原子复核容量并分配序号、时间。结果无法确认时返回 ErrOverrideUnknown。
	Write(ctx context.Context, change Override) (Override, error)
}

// OverrideProducts 每次直接向 product 核实归属和当前已发布脚本版本，不读配置缓存。
type OverrideProducts interface {
	ScriptVersion(ctx context.Context, key OverrideKey) (int64, error)
}

// OverrideAudit 是一条操作审计。请求阶段只记录前值，完成时记录后值或实际错误原因。
type OverrideAudit struct {
	OverrideKey
	Action        string
	Before, After *Override
	ErrorReason   string
}

// OverrideAuditor 在操作前后分别等待一条审计持久化确认。
type OverrideAuditor interface {
	Record(ctx context.Context, entry OverrideAudit) error
}

// OverrideMetrics 记录手动打开数、同步失败与执行后的审计丢失。
type OverrideMetrics interface {
	SetOverrides(n int)
	OverrideSyncFailure()
	AuditResultFailure()
}

// Overrides 为平台管理员提供脚本熔断干预。
type Overrides struct {
	store    OverrideStore
	products OverrideProducts
	audit    OverrideAuditor
	metrics  OverrideMetrics
	logger   *slog.Logger
	clock    clock.Clock
}

// NewOverrides 创建人工干预用例。
func NewOverrides(store OverrideStore, products OverrideProducts, audit OverrideAuditor,
	metrics OverrideMetrics, logger *slog.Logger, clk clock.Clock,
) *Overrides {
	return &Overrides{store: store, products: products, audit: audit, metrics: metrics, logger: logger, clock: clk}
}

// Get 核实产品归属后返回最近一次人工干预。版本更新后仍能看到旧版本的干预。
func (u *Overrides) Get(ctx context.Context, productID uuid.UUID) (Override, error) {
	target, err := overrideTarget(ctx, productID)
	if err != nil {
		return Override{}, err
	}
	current, _, err := u.inspect(ctx, target)
	return current, err
}

// Change 打开或重置指定版本的熔断。重复打开不写审计，重复重置仍须清除已重新累积的自动计数。
func (u *Overrides) Change(ctx context.Context, productID uuid.UUID, version int64, action OverrideAction,
) (Override, error) {
	target, err := overrideTarget(ctx, productID)
	if err != nil {
		return Override{}, err
	}
	if version <= 0 {
		return Override{}, errorx.InvalidField("script_version", "脚本版本必须大于零")
	}
	if action != OverrideOpen && action != OverrideReset {
		return Override{}, errorx.InvalidField("action", "干预方式无效")
	}
	target.Action, target.ScriptVersion = action, version
	pre, cancel := context.WithTimeout(ctx, overridePreflightTimeout)
	defer cancel()
	before, count, err := u.inspect(pre, target)
	if err != nil {
		return Override{}, err
	}
	if action == OverrideOpen && before.Action == OverrideOpen && before.ScriptVersion == version {
		return before, nil
	}
	if before.Action == "" && count >= MaxOverrides {
		if err := u.makeRoom(pre); err != nil {
			return Override{}, err
		}
	}
	// 完成执行前的审计和一次控制表写入至少要留出 1.5 s，执行后审计可在请求超时后完成。
	deadline, ok := ctx.Deadline()
	if pre.Err() != nil || (ok && u.clock.Until(deadline) < overrideAuditTimeout+overrideStoreTimeout) {
		return Override{}, ErrOverrideUnavailable
	}
	return u.apply(ctx, before, target)
}

func overrideTarget(ctx context.Context, productID uuid.UUID) (Override, error) {
	p, ok := principal.From(ctx)
	if !ok || p.Type != principal.TypeUser || !p.PlatformAdmin {
		return Override{}, errorx.PermissionDenied(errorx.ReasonPermissionDenied, "仅平台管理员可以干预脚本熔断")
	}
	user, uidErr := uuid.Parse(p.ID)
	tenant, tidErr := uuid.Parse(p.TenantID)
	if uidErr != nil || tidErr != nil || user == uuid.Nil || tenant == uuid.Nil {
		return Override{}, errorx.PermissionDenied(errorx.ReasonPermissionDenied, "缺少有效的操作者或目标租户")
	}
	if productID == uuid.Nil {
		return Override{}, errorx.InvalidField("name", "产品 ID 无效")
	}
	return Override{TenantID: tenant, ProductID: productID, UserID: user}, nil
}

func (u *Overrides) inspect(ctx context.Context, target Override) (Override, int, error) {
	call, done := context.WithTimeout(ctx, time.Second)
	version, err := u.products.ScriptVersion(call, target.OverrideKey)
	done()
	switch {
	case errors.Is(err, ErrOverrideProductNotFound):
		return Override{}, 0, ErrOverrideProductNotFound.WithMetadata("product", target.ProductID.String())
	case err != nil:
		return Override{}, 0, ErrOverrideUnavailable.WithCause(err)
	case target.Action != "" && version != target.ScriptVersion:
		return Override{}, 0, ErrOverrideVersionMismatch.WithMetadata("product", target.ProductID.String(),
			"script_version", strconv.FormatInt(target.ScriptVersion, 10),
			"current_version", strconv.FormatInt(version, 10))
	}
	read, cancel := context.WithTimeout(ctx, overrideStoreTimeout)
	defer cancel()
	entry, count, err := u.store.Lookup(read, target.OverrideKey)
	if err != nil {
		return Override{}, 0, ErrOverrideUnavailable.WithCause(err)
	}
	if entry.Action == "" || entry.expired(u.clock.Now()) {
		entry = Override{OverrideKey: target.OverrideKey}
	}
	return entry, count, nil
}

// apply 从第一条审计开始与调用方取消解耦，仍保留操作者、追踪与请求 ID（ADR-0043）。
func (u *Overrides) apply(ctx context.Context, before, target Override) (Override, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*overrideAuditTimeout+overrideStoreTimeout)
	defer cancel()
	request := OverrideAudit{OverrideKey: target.OverrideKey, Action: string(target.Action) + "_requested"}
	if before.Action != "" {
		request.Before = &before
	}
	if err := u.record(ctx, request); err != nil {
		return Override{}, ErrOverrideUnavailable.WithCause(err)
	}
	write, done := context.WithTimeout(ctx, overrideStoreTimeout)
	result, err := u.store.Write(write, target)
	done()
	action := "opened"
	if target.Action == OverrideReset {
		action = "reset"
	}
	entry := OverrideAudit{OverrideKey: target.OverrideKey, Action: action}
	outcome := "succeeded"
	if err == nil {
		entry.After = &result
	} else {
		if !errors.Is(err, ErrOverrideUnknown) && !errors.Is(err, ErrOverrideQuota) {
			err = ErrOverrideUnavailable.WithCause(err)
		}
		entry.ErrorReason = errorx.ReasonOf(err)
		outcome = "failed"
	}
	if auditErr := u.record(ctx, entry); auditErr != nil {
		u.metrics.AuditResultFailure()
		// grpcx 已将 request_id 放入请求上下文，WithoutCancel 保留该字段。
		u.logger.ErrorContext(ctx, "脚本熔断执行结果审计发布失败", "resource_name", target.Name(),
			"action", action, "result", outcome, "error_reason", entry.ErrorReason, log.Err(auditErr))
	}
	return result, err
}

func (u *Overrides) record(ctx context.Context, entry OverrideAudit) error {
	call, cancel := context.WithTimeout(ctx, overrideAuditTimeout)
	defer cancel()
	return u.audit.Record(call, entry)
}
