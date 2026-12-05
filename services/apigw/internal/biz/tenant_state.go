package biz

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/log"
)

// 本文件实现租户封禁表（设计第 5.7、6.2 节，ADR-0031 约定 5）：dom.iam.tenant.* 事件按版本合并（含跳变上限），
// 以及每副本一个的全量重建工作器（_gen begin → 分页合并 → finish）。表是否可信只看 _synced；请求路径的判定在 Guard。

// 租户事件合并结果（iot_apigw_tenant_state_events_total 的 result）。
const (
	TenantEventApplied      = "applied"
	TenantEventStale        = "stale"
	TenantEventRejectedJump = "rejected_jump"
	TenantEventInvalid      = "invalid"
	TenantEventError        = "error"
)

// 全量重建的触发原因（iot_apigw_tenant_state_rebuilds_total 的 trigger）与结果。
const (
	RebuildStartup       = "startup"
	RebuildUnsynced      = "unsynced"
	RebuildUnknownTenant = "unknown_tenant"
	RebuildVersionJump   = "version_jump"
	RebuildDLQ           = "dlq"
	RebuildResync        = "resync"

	rebuildOK    = "ok"
	rebuildError = "error"
	rebuildLost  = "lost"
)

// maxPageTokenRestarts 是一次重建中游标失效后从第一页重来的次数上限（避免游标反复失效时无限循环）。
const maxPageTokenRestarts = 3

var (
	// ErrPageTokenInvalid 表示 ListTenantStates 的游标非法或已失效（iam 返回 INVALID_ARGUMENT），从第一页重新查询。
	ErrPageTokenInvalid = errors.New("apigw: 租户状态列表的游标已失效")
	// ErrRebuildLost 表示重建过程中封禁哈希丢失（finish 时 _gen 已变），本次重建不标记完成。
	ErrRebuildLost = errors.New("apigw: 重建过程中租户状态表丢失")
	// ErrInvalidEvent 表示事件内容非法（字段缺失、ID 非法、与 ce-tenant 不一致等），消费者按永久错误转入 DLQ。
	ErrInvalidEvent = errors.New("apigw: 事件内容非法")
)

// TenantEvent 是一条 dom.iam.tenant.{created,disabled,enabled} 的内容：created 与 enabled 为正常，disabled 为停用；
// 版本为 aggregate_version（tenant.revision）。
type TenantEvent struct {
	Record    TenantRecord
	OccurTime time.Time
}

// TenantStateConfig 是租户状态表的参数（conf.TenantStateConfig 的子集）。
type TenantStateConfig struct {
	// PageSize 为 ListTenantStates 的页大小。
	PageSize int
	// MinInterval 为每副本两次全量重建开始时刻的最小间隔。
	MinInterval time.Duration
	// MaxVersionJump 为事件的版本跳变上限。
	MaxVersionJump int64
	// RetryBackoff 为重建失败（error 或 lost）后重新排队的退避。
	RetryBackoff Backoff
}

// TenantStates 是租户封禁表的用例：事件合并、全量重建与未知租户的回源等待。可并发使用；重建由 RunRebuilder 串行执行
// （每副本 singleflight），并发的请求合并为同一次重建。
type TenantStates struct {
	store   TenantStateStore
	source  TenantStateSource
	reader  StateReader
	metrics TenantStateMetrics
	clock   clock.Clock
	logger  *slog.Logger
	cfg     TenantStateConfig

	wake chan struct{}
	mu   sync.Mutex
	// next 为尚未开始的下一次重建：请求都并入它，因此等待者等到的重建一定在请求之后开始。
	next *rebuildRun
	// completed 在每次重建结束时关闭并替换（通知等待者重新读表）。
	completed chan struct{}
	// lastStart 为上一次重建开始的时刻（只由工作器读写）。
	lastStart time.Time
}

// rebuildRun 是一次重建；done 关闭后 err 可读。
type rebuildRun struct {
	trigger string
	done    chan struct{}
	err     error
}

// NewTenantStates 创建租户封禁表用例。
func NewTenantStates(store TenantStateStore, source TenantStateSource, reader StateReader, metrics TenantStateMetrics,
	clk clock.Clock, logger *slog.Logger, cfg TenantStateConfig,
) (*TenantStates, error) {
	if store == nil || source == nil || reader == nil || metrics == nil || clk == nil || logger == nil {
		return nil, errors.New("apigw: 租户状态表需要存储、列表来源、读取端、指标、时钟与日志")
	}
	if cfg.PageSize < 1 || cfg.MinInterval <= 0 || cfg.MaxVersionJump < 1 ||
		cfg.RetryBackoff.Base <= 0 || cfg.RetryBackoff.Max < cfg.RetryBackoff.Base {
		return nil, errors.New("apigw: 租户状态表参数非法")
	}
	return &TenantStates{
		store: store, source: source, reader: reader, metrics: metrics, clock: clk, logger: logger, cfg: cfg,
		wake: make(chan struct{}, 1), completed: make(chan struct{}),
	}, nil
}

// ApplyEvent 按版本合并一条租户事件：非法事件返回 ErrInvalidEvent（转入 DLQ）；写入失败或 WAITAOF 计数不足原样返回
// （退避重投）；跳变超过上限时不写入，确认消息并触发异步全量重建。只对写入成功的事件观测生效延迟。
func (t *TenantStates) ApplyEvent(ctx context.Context, ev TenantEvent) error {
	if err := validTenantEvent(ev); err != nil {
		t.metrics.TenantStateEvent(TenantEventInvalid)
		return fmt.Errorf("%w: 租户事件 %s: %w", ErrInvalidEvent, ev.Record.TenantID, err)
	}
	res, err := t.store.MergeEvent(ctx, ev.Record, t.cfg.MaxVersionJump)
	if err != nil {
		t.metrics.TenantStateEvent(TenantEventError)
		return fmt.Errorf("合并租户 %s 的状态事件: %w", ev.Record.TenantID, err)
	}
	switch res {
	case MergeApplied:
		t.metrics.TenantStateEvent(TenantEventApplied)
		t.metrics.TenantStateLag(t.clock.Since(ev.OccurTime).Seconds())
	case MergeStale:
		t.metrics.TenantStateEvent(TenantEventStale)
	case MergeRejectedJump:
		t.metrics.TenantStateEvent(TenantEventRejectedJump)
		t.logger.WarnContext(ctx, "租户状态事件的版本跳变超过上限，未写入并触发全量重建",
			"tenant_id", ev.Record.TenantID.String(), "version", ev.Record.Entry.Version,
			"max_version_jump", t.cfg.MaxVersionJump)
		t.Trigger(RebuildVersionJump)
	default:
		t.metrics.TenantStateEvent(TenantEventError)
		return fmt.Errorf("合并租户 %s 的状态事件: 未知的合并结果 %d", ev.Record.TenantID, res)
	}
	return nil
}

// Reject 记录一条无法解码的租户事件（计 invalid），返回包装了 ErrInvalidEvent 的错误（转入 DLQ）。
func (t *TenantStates) Reject(cause error) error {
	t.metrics.TenantStateEvent(TenantEventInvalid)
	return fmt.Errorf("%w: 租户事件: %w", ErrInvalidEvent, cause)
}

func validTenantEvent(ev TenantEvent) error {
	if ev.OccurTime.IsZero() {
		return errors.New("缺少 occur_time")
	}
	return validTenantRecord(ev.Record)
}

// validTenantRecord 校验租户 ID、状态与版本（版本必须为正）。
func validTenantRecord(r TenantRecord) error {
	switch {
	case r.TenantID == uuid.Nil:
		return errors.New("缺少租户 ID")
	case r.Entry.Status != TenantActive && r.Entry.Status != TenantDisabled:
		return fmt.Errorf("租户状态 %d 非法", r.Entry.Status)
	case r.Entry.Version < 1:
		return fmt.Errorf("租户版本 %d 非法", r.Entry.Version)
	default:
		return nil
	}
}

// Invalidate 删除 _synced 与 _gen（apigw-dom-tenant 将新建或有序号缺口，OnGap）：请求转为 503，直到之后的重建完成。
func (t *TenantStates) Invalidate(ctx context.Context) error {
	if err := t.store.Invalidate(ctx); err != nil {
		return fmt.Errorf("使租户状态表失效: %w", err)
	}
	t.Trigger(RebuildUnsynced)
	return nil
}

// Trigger 请求一次异步全量重建（不等待）；与尚未开始的重建合并。
func (t *TenantStates) Trigger(trigger string) { t.request(trigger) }

// RebuildNow 请求一次全量重建并等待它结束，返回该次重建的结果（启动重建与 DLQ 处置的退避循环使用；失败的重建另由
// 工作器退避重新排队，这些循环之后的 RebuildNow 并入同一次排队的重建）。
func (t *TenantStates) RebuildNow(ctx context.Context, trigger string) error {
	run, _ := t.request(trigger)
	select {
	case <-run.done:
		return run.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// request 把请求并入下一次重建并唤醒工作器，返回该次重建与当前的完成通知。
func (t *TenantStates) request(trigger string) (*rebuildRun, <-chan struct{}) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.next == nil {
		t.next = &rebuildRun{trigger: trigger, done: make(chan struct{})}
	}
	select {
	case t.wake <- struct{}{}:
	default:
	}
	return t.next, t.completed
}

// RunRebuilder 是每副本的重建工作器（app 组件），阻塞直到 ctx 取消：按请求串行执行全量重建，两次开始之间至少间隔
// MinInterval（间隔内到达的请求并入同一次重建）。失败的重建（error 或 lost）由工作器按 RetryBackoff 退避后重新排队
// （1s 起、上限 30s；开始间隔仍受 MinInterval 约束），直到一次成功；启动与 DLQ 处置的退避循环等待的是同一次重建。
func (t *TenantStates) RunRebuilder(ctx context.Context) error {
	defer t.failPending(ctx)
	// 失败重试的状态只由工作器读写：retryC 为 nil 表示没有待触发的重试
	var (
		failures    int
		retry       clock.Timer
		retryC      <-chan time.Time
		lastTrigger string
	)
	stopRetry := func() {
		if retry != nil {
			retry.Stop()
			retry, retryC = nil, nil
		}
	}
	defer stopRetry()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-retryC:
			// 重试请求回到 wake：仍经过最小间隔与请求合并
			retry, retryC = nil, nil
			t.request(lastTrigger)
			continue
		case <-t.wake:
		}
		// lastStart 只由工作器读写
		if wait := t.cfg.MinInterval - t.clock.Since(t.lastStart); !t.lastStart.IsZero() && wait > 0 {
			timer := t.clock.NewTimer(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil
			case <-timer.C():
			}
		}
		t.mu.Lock()
		run := t.next
		t.next = nil
		t.mu.Unlock()
		if run == nil {
			continue
		}
		t.lastStart = t.clock.Now()
		run.err = t.rebuild(ctx, run.trigger)
		close(run.done)
		t.mu.Lock()
		close(t.completed)
		t.completed = make(chan struct{})
		t.mu.Unlock()
		stopRetry()
		if run.err == nil {
			failures = 0
			continue
		}
		failures++
		lastTrigger = run.trigger
		retry = t.clock.NewTimer(t.cfg.RetryBackoff.Delay(failures))
		retryC = retry.C()
	}
}

// failPending 在工作器退出时结束尚未开始的重建，使等待者立即返回。
func (t *TenantStates) failPending(ctx context.Context) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.next != nil {
		t.next.err = fmt.Errorf("重建工作器已退出: %w", context.Cause(ctx))
		close(t.next.done)
		t.next = nil
	}
}

// rebuild 执行一次全量重建并记录结果与耗时（span apigw.TenantStateRebuild）。
func (t *TenantStates) rebuild(ctx context.Context, trigger string) error {
	ctx, span := otel.Tracer(tracerName).Start(ctx, "apigw.TenantStateRebuild")
	defer span.End()
	span.SetAttributes(attribute.String("iot.trigger", trigger))
	start := t.clock.Now()
	err := t.doRebuild(ctx)
	result := rebuildOK
	switch {
	case errors.Is(err, ErrRebuildLost):
		result = rebuildLost
	case err != nil:
		result = rebuildError
	}
	t.metrics.TenantStateRebuild(trigger, result, t.clock.Since(start).Seconds())
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, result)
		t.logger.WarnContext(ctx, "租户状态表全量重建失败", "trigger", trigger, "result", result, log.Err(err))
	}
	return err
}

// doRebuild：begin（HSETNX _gen）→ 按页合并 ListTenantStates（游标失效从第一页重来）→ finish（_gen 不变才写 _synced）。
func (t *TenantStates) doRebuild(ctx context.Context) error {
	gen, err := t.store.BeginRebuild(ctx)
	if err != nil {
		return fmt.Errorf("开始重建: %w", err)
	}
	token, restarts := "", 0
	for {
		next, err := t.mergePage(ctx, token)
		if errors.Is(err, ErrPageTokenInvalid) && token != "" && restarts < maxPageTokenRestarts {
			token, restarts = "", restarts+1
			continue
		}
		if err != nil {
			return err
		}
		if next == "" {
			break
		}
		token = next
	}
	completed, err := t.store.FinishRebuild(ctx, gen)
	if err != nil {
		return fmt.Errorf("完成重建: %w", err)
	}
	if !completed {
		return ErrRebuildLost
	}
	return nil
}

// mergePage 查询并合并一页，返回下一页令牌（为空表示最后一页）。
func (t *TenantStates) mergePage(ctx context.Context, token string) (string, error) {
	page, err := t.source.ListTenantStates(ctx, token, t.cfg.PageSize)
	if err != nil {
		return "", fmt.Errorf("查询租户状态列表: %w", err)
	}
	for _, r := range page.Records {
		if err := validTenantRecord(r); err != nil {
			return "", fmt.Errorf("租户状态列表中的 %s: %w", r.TenantID, err)
		}
	}
	if len(page.Records) > 0 {
		if err := t.store.MergeRebuildPage(ctx, page.Records); err != nil {
			return "", fmt.Errorf("合并租户状态列表: %w", err)
		}
	}
	return page.NextPageToken, nil
}

// tenantLookup 是未知租户回源等待的结果。
type tenantLookup struct {
	entry TenantEntry
	found bool
	// definitive 表示结论来自本请求到达之后开始并成功完成的重建（不在表中即可判定不存在）。
	definitive bool
}

// awaitTenant 触发一次重建（trigger unknown_tenant）并等待至多 wait：本请求到达之后开始的重建完成时给出确定结论；
// 期间任一重建完成后表中出现该租户即返回。超时、重建失败或表未同步时返回非确定结论或错误。
func (t *TenantStates) awaitTenant(ctx context.Context, tenant uuid.UUID, wait time.Duration) (tenantLookup, error) {
	run, completed := t.request(RebuildUnknownTenant)
	timer := t.clock.NewTimer(wait)
	defer timer.Stop()
	for {
		select {
		case <-run.done:
			if run.err != nil {
				return tenantLookup{}, run.err
			}
			l, err := t.lookup(ctx, tenant)
			l.definitive = err == nil
			return l, err
		case <-completed:
			l, err := t.lookup(ctx, tenant)
			if err != nil || l.found {
				return l, err
			}
			t.mu.Lock()
			completed = t.completed
			t.mu.Unlock()
		case <-timer.C():
			return tenantLookup{}, nil
		case <-ctx.Done():
			return tenantLookup{}, ctx.Err()
		}
	}
}

// lookup 读取一个租户的条目；表未同步时返回 ErrStateUnavailable。
func (t *TenantStates) lookup(ctx context.Context, tenant uuid.UUID) (tenantLookup, error) {
	snap, err := t.reader.ReadState(ctx, StateQuery{Tenants: []uuid.UUID{tenant}})
	if err != nil {
		return tenantLookup{}, err
	}
	if !snap.Synced {
		return tenantLookup{}, ErrStateUnavailable
	}
	e, ok := snap.Tenants[tenant]
	return tenantLookup{entry: e, found: ok}, nil
}

// RunResync 是周期对账（app 组件）：每隔 interval 在已同步的表上触发一次异步全量重建，阻塞直到 ctx 取消。
func (t *TenantStates) RunResync(ctx context.Context, interval time.Duration) error {
	ticker := t.clock.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C():
			t.Trigger(RebuildResync)
		}
	}
}

// tracerName 是 biz 层 span 的 instrumentation scope。
const tracerName = "github.com/linxin2429/Starling/services/apigw/internal/biz"
