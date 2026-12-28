package lro

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"time"

	"github.com/google/uuid"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"gorm.io/gorm"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/pkg/metrics"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
)

// OnTerminal 在任务进入任何终态的同一事务内调用（成功、取消、永久失败、最后一次投递失败、清理置失败），
// 由服务清理暂存行、扣减活动任务计数等；返回错误时整个事务回滚。调用时 t 已是终态（t.State == to）。
type OnTerminal func(ctx context.Context, tx *gorm.DB, t *Task, to State) error

// AfterTerminal 在终态事务提交后调用（事务外，如中止未完成的分片上传）；返回的错误只计数
// （iot_lro_after_terminal_errors_total）并记 WARN 日志，不重试；事务回滚时不调用。
type AfterTerminal func(ctx context.Context, t *Task, to State) error

// StoreOptions 定制 Store。
type StoreOptions struct {
	// Service 为服务名（subject task.<svc>.<kind>、ce-type、指标 svc 标签与 updated_by=system:<svc>）；必填。
	Service string
	// OnTerminal 为终态钩子；必填。
	OnTerminal OnTerminal
	// AfterTerminal 为提交后钩子；可空。
	AfterTerminal AfterTerminal
	// Publisher 在提交后发布实时任务变化。为空时关闭推送。
	Publisher *mq.Publisher
	// NotifyTask 在提交后判断是否推送该任务。为空时推送所有已登记的任务。
	// 回调应只读且无副作用，例如跳过不对用户开放的内部托管任务。
	NotifyTask func(*Task) bool
	// Collections 按 kind 登记任务资源名的集合段，例如 import 对应 deviceImportTasks。
	// 启用推送时，执行者和新建任务都必须有对应的登记。
	Collections map[string]string
	// Clock 为时间来源，默认系统时钟。
	Clock clock.Clock
	// IDs 为任务 ID 生成器（Task.ID 为空时使用），默认 UUIDv7。
	IDs idgen.Generator
	// Metrics 为指标集合，默认只创建不注册。
	Metrics *Metrics
	// Logger 为日志器（只用于 AfterTerminal 的失败），默认 slog.Default()。
	Logger *slog.Logger
}

// eventWriter 是 Store 依赖的 outbox 写入能力，*outbox.Writer 满足该接口。
type eventWriter interface {
	AddAt(ctx context.Context, tx *gorm.DB, ev mq.Event, at time.Time) error
}

// Store 是任务表的读写入口，绑定一张任务表与服务的 outbox；两个钩子在构造时注入一次，由 Runner、Cleaner 与
// RequestCancel 共用。所有写方法都在调用方给出的事务内执行。并发安全。
//
// 列表不由本包提供：服务的 data 层按 SchemaUp 固定的列查询任务表（过滤与分页用 pkg/db 与 pkg/pagination）。
type Store struct {
	table, svc    string
	actor, domain string
	repo          repo
	events        eventWriter
	publisher     *mq.Publisher
	notifyTask    func(*Task) bool
	collections   map[string]string
	onTerminal    OnTerminal
	afterTerminal AfterTerminal
	clock         clock.Clock
	ids           idgen.Generator
	metrics       *Metrics
	logger        *slog.Logger
}

// NewStore 创建 Store：table 为任务表名（与 SchemaUp 一致），w 为服务的 outbox 写入器。
func NewStore(table string, w *outbox.Writer, opts StoreOptions) (*Store, error) {
	if w == nil {
		return nil, errors.New("lro: outbox 写入器不能为空")
	}
	return newStore(table, w, pgRepo{table: table}, opts)
}

func newStore(table string, w eventWriter, r repo, opts StoreOptions) (*Store, error) {
	if err := validateTable(table); err != nil {
		return nil, err
	}
	if opts.Service == "" || validKind(opts.Service) != nil {
		return nil, fmt.Errorf("lro: 服务名 %q 不合规（小写字母开头，只含 [a-z0-9_]）", opts.Service)
	}
	if opts.OnTerminal == nil {
		return nil, errors.New("lro: OnTerminal 不能为空")
	}
	s := &Store{
		table: table, svc: opts.Service, actor: "system:" + opts.Service, domain: opts.Service + ".iot",
		repo: r, events: w, onTerminal: opts.OnTerminal, afterTerminal: opts.AfterTerminal,
		clock: opts.Clock, ids: opts.IDs, metrics: opts.Metrics, logger: opts.Logger,
		publisher: opts.Publisher, notifyTask: opts.NotifyTask, collections: maps.Clone(opts.Collections),
	}
	if s.clock == nil {
		s.clock = clock.Real()
	}
	if s.ids == nil {
		s.ids = idgen.V7{}
	}
	if s.metrics == nil {
		s.metrics = NewMetrics(nil)
	}
	if s.logger == nil {
		s.logger = slog.Default()
	}
	if err := s.prepareUpdates(); err != nil {
		return nil, err
	}
	s.metrics.preinit(s.svc)
	return s, nil
}

// Service 返回服务名。
func (s *Store) Service() string { return s.svc }

// Create 在 tx 中创建任务并经 outbox 写入 step 0 的消息（与任务行、服务的配额计数与审计同事务提交）。
// 服务设置 TenantID、Kind、Params（JSON 对象，≤ MaxParamsBytes，可空）与 CreatedBy，ID 为空时生成；
// 其余字段由 Store 填写（排队中、step 0、创建时间与 progress_time 取当前时间），调用后 t 反映写入的内容。
func (s *Store) Create(ctx context.Context, tx *gorm.DB, t *Task) error {
	if t.TenantID == uuid.Nil || t.CreatedBy == "" {
		return fmt.Errorf("%w: 租户与创建者不能为空", ErrInvalidTask)
	}
	if err := s.checkKind(t.Kind); err != nil {
		return err
	}
	t.Params = orEmpty(t.Params)
	if err := checkJSON("params", t.Params, MaxParamsBytes, true); err != nil {
		return err
	}
	if t.ID == uuid.Nil {
		t.ID = s.ids.New()
	}
	now := s.clock.Now().UTC()
	t.State, t.PendingState, t.ProgressPercent, t.Step, t.Attempt, t.CancelRequested = StateQueued, "", 0, 0, 0, false
	t.Checkpoint, t.Result, t.Error = orEmpty(nil), orEmpty(nil), nil
	t.CreatedAt, t.ProgressTime, t.StartTime, t.EndTime = now, now, nil, nil
	if err := s.repo.insert(ctx, tx, t, now); err != nil {
		return err
	}
	if err := s.schedule(ctx, tx, t, time.Time{}); err != nil {
		return err
	}
	metrics.AddCtx(ctx, s.metrics.created.WithLabelValues(s.svc, t.Kind), 1)
	return nil
}

// Get 在 tx 中读取任务（不加锁）；不存在时返回 ErrNotFound。
func (s *Store) Get(ctx context.Context, tx *gorm.DB, tenantID, id uuid.UUID) (*Task, error) {
	return s.repo.load(ctx, tx, tenantID, id, false)
}

// RequestCancel 在 tx 中锁住任务行后请求取消，by 为请求者（写入 updated_by）：
//
//   - 排队中：直接变为 canceled，同事务调用 OnTerminal；调用方提交后必须调用 Committed 触发 AfterTerminal；
//   - 运行中且未请求过：设置 cancel_requested，由执行者在下一步的事务内处理（进入收尾或直接取消）；
//   - 已请求取消、已是 canceled 或已在收尾中且目标为 canceled：返回当前任务与 changed=false（服务据此不写审计）；
//   - succeeded、failed，或已在收尾中且目标为 succeeded / failed（pending_state 写入后不再改变，收尾后仍进入
//     原目标终态）：返回当前任务、changed=false 与 ErrFinished（服务映射为「任务已结束」，metadata 取
//     State 或 PendingState）；
//   - 不存在：返回 ErrNotFound。
//
// changed=false 时不修改任务。取消请求与步骤事务都要锁任务行，因此取消提交之后不会再调用普通步骤的 Apply；
// 已完成步骤的副作用保留。
func (s *Store) RequestCancel(ctx context.Context, tx *gorm.DB, tenantID, id uuid.UUID, by string,
) (t *Task, changed bool, err error) {
	t, err = s.repo.load(ctx, tx, tenantID, id, true)
	if err != nil {
		return nil, false, err
	}
	switch {
	case t.State == StateCanceled, t.CancelRequested, t.PendingState == StateCanceled:
		return t, false, nil
	case t.State.Terminal(), t.PendingState != "":
		return t, false, ErrFinished
	}
	t.CancelRequested = true
	if t.State == StateRunning {
		if err := s.repo.update(ctx, tx, t, s.clock.Now().UTC(), by); err != nil {
			return nil, false, err
		}
		return t, true, nil
	}
	if err := s.end(ctx, tx, t, StateCanceled, nil, PathCancel, by); err != nil {
		return nil, false, err
	}
	return t, true, nil
}

// Committed 在包含 RequestCancel 的事务提交后调用：任务在该事务内刚进入终态时计数、推送并调用 AfterTerminal，
// 否则什么也不做（可重复调用）。事务回滚时不要调用。Runner 与 Cleaner 在自己的事务提交后自动调用。
func (s *Store) Committed(ctx context.Context, t *Task) {
	if t == nil || t.ended == nil {
		return
	}
	path := t.ended.path
	t.ended = nil
	metrics.AddCtx(ctx, s.metrics.finished.WithLabelValues(s.svc, t.Kind, string(t.State), path), 1)
	s.publishUpdate(ctx, t)
	if s.afterTerminal == nil {
		return
	}
	if err := s.afterTerminal(ctx, t, t.State); err != nil {
		metrics.AddCtx(ctx, s.metrics.afterErrors.WithLabelValues(s.svc, t.Kind), 1)
		s.logger.WarnContext(ctx, "任务终态的事务外清理失败，不重试", "task_id", t.ID.String(),
			log.KeyTenantID, t.TenantID.String(), "kind", t.Kind, "state", string(t.State), log.Err(err))
	}
}

// end 把任务置为终态 to 并在同一事务内调用 OnTerminal；st 非空时覆盖 error（为空时保留已有的，如收尾目标的原因）。
func (s *Store) end(ctx context.Context, tx *gorm.DB, t *Task, to State, st *statuspb.Status, path, by string) error {
	now := s.clock.Now().UTC()
	t.State, t.PendingState, t.EndTime, t.ProgressTime = to, "", &now, now
	if st != nil {
		t.Error = st
	}
	if to == StateSucceeded {
		t.ProgressPercent = 100
	}
	if err := s.repo.update(ctx, tx, t, now, by); err != nil {
		return err
	}
	if err := s.onTerminal(ctx, tx, t, to); err != nil {
		return fmt.Errorf("lro: 任务 %s 的终态钩子: %w", t.ID, err)
	}
	t.ended = &ending{path: path}
	return nil
}

// schedule 经 outbox 写入执行 t.Step 的步骤消息（与任务行同事务）。
func (s *Store) schedule(ctx context.Context, tx *gorm.DB, t *Task, at time.Time) error {
	err := s.events.AddAt(ctx, tx, mq.Event{
		Subject: mq.TaskSubject(s.svc, t.Kind),
		Type:    StepEventType(s.svc, t.Kind),
		Tenant:  t.TenantID,
		Payload: &eventv1.TaskStep{TenantId: t.TenantID.String(), TaskId: t.ID.String(), Kind: t.Kind, Step: t.Step},
	}, at)
	if err != nil {
		return fmt.Errorf("lro: 写入任务 %s 第 %d 步的消息: %w", t.ID, t.Step, err)
	}
	return nil
}

// status 把错误映射为写入 error 列的 google.rpc.Status（与 gRPC 错误相同：带 ErrorInfo，内部错误不暴露原始消息）。
func (s *Store) status(err error) *statuspb.Status {
	if err == nil {
		return nil
	}
	return grpcx.ToStatus(err, s.domain, nil, nil).Proto()
}

// StepEventType 返回任务步骤消息的 ce-type：iot.<svc>.<kind>.step_scheduled.v1（ADR-0036 约定 2）。
func StepEventType(svc, kind string) string { return "iot." + svc + "." + kind + ".step_scheduled.v1" }
