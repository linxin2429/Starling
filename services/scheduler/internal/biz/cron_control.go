package biz

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/cronexpr"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/pagination"
)

// RequestKey 绑定租户、方法、请求 ID 以及含实际登记方的参数摘要。
type RequestKey struct {
	CronKey
	Method    string
	RequestID uuid.UUID
	Digest    [sha256.Size]byte
}

// CronRepo 只在应用账号的租户事务内执行。管理与分片任务共享相同的定义、游标锁顺序。
type CronRepo interface {
	ClaimRequest(context.Context, RequestKey, time.Time) (*CronResult, error)
	FinishRequest(context.Context, RequestKey, CronResult, time.Time) error
	LockCron(context.Context, CronKey) (*CronSchedule, error)
	ReadCron(context.Context, CronKey) (*CronSchedule, error)
	History(context.Context, CronRange) (int64, []Occurrence, error)
	ReadTimer(context.Context, TimerKey) (*TimerProof, error)
	SaveCron(context.Context, []*CronWrite, int64) error
	ReadCandidates(context.Context, uuid.UUID, []uuid.UUID) ([]*CronSchedule, error)
	LockCandidates(context.Context, uuid.UUID, []uuid.UUID) ([]*CronSchedule, time.Time, error)
}

// CronAudit 将变更前后的日历和结果投递意图写入同一事务。敏感载荷与追踪上下文不入审计。
type CronAudit interface {
	Change(context.Context, *CronSchedule, *CronSchedule, bool, Outcome) error
	Inspection(context.Context, InspectionReport) error
}

// CronOptions 绑定日历、事务和全副本预算。一次性与周期登记共享近似配额缓存。
type CronOptions struct {
	Enabled    bool
	Quota      int64
	Catalog    *cronexpr.Catalog
	Repo       CronRepo
	Audit      CronAudit
	Pagination *pagination.Codec
	Metrics    CronMetrics
}

// Calendar 管理周期计划的登记、查询及原计划点决定，不持锁访问消息总线。
type Calendar struct {
	*Registrar
	cron CronOptions
}

// NewCalendar 使用登记器的事务、时钟、ID 和总量配额建立周期计划用例。
func NewCalendar(r *Registrar, o CronOptions) *Calendar { return &Calendar{Registrar: r, cron: o} }

func (c *Calendar) now() time.Time {
	return c.opts.Clock.Now().UTC().Truncate(time.Microsecond)
}

func businessKey(key string) bool {
	id, err := idgen.Parse(key)
	return err == nil && id.Version() == 7 && id.Variant() == uuid.RFC4122 && id.String() == key
}

func validateCronKey(k CronKey) error {
	if k.System || (k.Owner != "rule" && k.Owner != "data") {
		return forbiddenKind()
	}
	if k.TenantID == uuid.Nil {
		return errorx.InvalidField("tenant_id", "需要租户 UUID")
	}
	if !businessKey(k.Name) {
		return errorx.InvalidField("key", "需要小写 UUIDv7 业务键")
	}
	return nil
}

func validateChange(c *CronChange) error {
	if err := validateCronKey(c.CronKey); err != nil {
		return err
	}
	if c.RequestID != uuid.Nil && (c.RequestID.Version() != 4 || c.RequestID.Variant() != uuid.RFC4122) {
		return errorx.InvalidField("request_id", "需要 UUIDv4")
	}
	if c.Revision <= 0 {
		if c.Disable {
			return errorx.InvalidField("max_revision", "停用上界必须为正数")
		}
		return errorx.InvalidField("revision", "修订必须为正数")
	}
	if c.Disable {
		return nil
	}
	return validateDefinition(c)
}

func validateDefinition(c *CronChange) error {
	if c.StartAt == nil || c.StartAt.Nanosecond()%1000 != 0 ||
		c.StartAt.UTC().Year() < 1 || c.StartAt.UTC().Year() > 9999 {
		return errorx.InvalidField("start_time", "须为有效的微秒精度时间戳")
	}
	if c.Policy != Latest && (c.Policy != Skip || c.Owner == "data") {
		return errorx.InvalidField("misfire_policy", "无效的漏点策略")
	}
	if len(c.Payload) > 4096 {
		return errorx.InvalidField("payload", "引用不得超过 4096 字节")
	}
	return nil
}

func (c *Calendar) prepare(change *CronChange) (time.Time, error) {
	if change.Disable {
		return time.Time{}, nil
	}
	if change.TimeZone == "UTC" && change.TZDBVersion == "" {
		change.TZDBVersion = "UTC"
	}
	if change.TimeZone != "UTC" && change.TZDBVersion != cronexpr.Version {
		return time.Time{}, errorx.InvalidField("tzdb_version", "时区数据版本未登记")
	}
	s, err := c.cron.Catalog.Parse(change.Expression, change.TimeZone, change.TZDBVersion)
	if errors.Is(err, cronexpr.ErrZone) {
		return time.Time{}, errorx.InvalidField("time_zone", "时区与数据版本不匹配")
	}
	if err != nil {
		return time.Time{}, errorx.InvalidField("expression", "没有有效的五段日历表达式")
	}
	change.StartAt = new(change.StartAt.UTC())
	t, err := s.AtOrAfter(*change.StartAt)
	if err != nil {
		return time.Time{}, errorx.InvalidField("start_time", "有界搜索内没有可用计划时刻")
	}
	return t, nil
}

// requestKey 用长度前缀区分任意二进制载荷和各文本字段，不把每次重试不同的链路信息纳入摘要。
func requestKey(c *CronChange) RequestKey {
	k := RequestKey{CronKey: c.CronKey, RequestID: c.RequestID, Method: "UpsertCron"}
	if c.Disable {
		k.Method = "DisableCron"
	}
	var b []byte
	b = append(b, c.TenantID[:]...)
	b = binary.BigEndian.AppendUint64(b, uint64(c.Revision)) //nolint:gosec // 已校验为正修订。
	if !c.Disable {
		b = binary.BigEndian.AppendUint64(b, uint64(c.StartAt.UnixMicro()))
	}
	fields := []string{k.Method, c.Owner, c.Name, c.Expression, c.TimeZone, c.TZDBVersion, string(c.Policy)}
	for _, field := range fields {
		b = binary.BigEndian.AppendUint64(b, uint64(len(field)))
		b = append(b, field...)
	}
	k.Digest = sha256.Sum256(append(b, c.Payload...))
	return k
}

// Change 条件登记或停用。请求 ID 一致时重放首次已提交结果，无权改变内置日历。
func (c *Calendar) Change(ctx context.Context, change CronChange) (CronResult, error) {
	if err := validateChange(&change); err != nil {
		return CronResult{}, err
	}
	return c.change(ctx, &change)
}

func (c *Calendar) change(ctx context.Context, change *CronChange) (CronResult, error) {
	first, err := c.prepare(change)
	if err != nil {
		return CronResult{}, err
	}
	var result committedChange
	p := c.quota.begin(account{tenant: change.TenantID, owner: change.Owner})
	for range 3 {
		err = c.opts.Tx.InTx(ctx, change.TenantID, func(ctx context.Context) error {
			c.quota.finish(ctx, p, false)
			var err error
			result, err = c.writeChange(ctx, change, first, p)
			return err
		})
		c.quota.finish(ctx, p, err == nil)
		if !errors.Is(err, ErrConcurrentCreate) {
			break
		}
	}
	if err != nil {
		return CronResult{}, storeError(err)
	}
	if gap := result.gap; gap != nil && c.cron.Metrics != nil {
		c.cron.Metrics.CronDecision(gap.Plan.Owner, gap.GapPolicy, string(gap.Record.Reason))
	}
	return result.response, nil
}

type committedChange struct {
	response CronResult
	gap      *CronWrite
}

func (c *Calendar) writeChange(ctx context.Context, change *CronChange, first time.Time,
	p *reservation,
) (committedChange, error) {
	var committed committedChange
	var key RequestKey
	if change.RequestID != uuid.Nil {
		key = requestKey(change)
		previous, err := c.cron.Repo.ClaimRequest(ctx, key, c.now())
		if err != nil {
			return committed, err
		}
		if previous != nil {
			committed.response = *previous
			return committed, nil
		}
	}
	before, err := c.cron.Repo.LockCron(ctx, change.CronKey)
	if err != nil {
		return committed, err
	}
	// 固定日历初始起点只在首次建立时取当日零点，换主与重启不改变既有进度。
	if change.System && before != nil {
		if before.Revision >= change.Revision {
			committed.response = before.result(Unchanged)
			return committed, nil
		}
		first, err = c.systemStart(change, before)
		if err != nil {
			return committed, err
		}
	}
	committed, err = c.applyChange(ctx, change, first, before, p)
	if err == nil && change.RequestID != uuid.Nil {
		err = c.cron.Repo.FinishRequest(ctx, key, committed.response, c.now())
	}
	return committed, err
}

func (c *Calendar) systemStart(change *CronChange, before *CronSchedule) (time.Time, error) {
	// 已有计划升版取实际切换点，避免再次覆盖今日已决定的计划点。
	next := c.now()
	if before.StartAt != nil && !next.After(*before.StartAt) {
		next = before.StartAt.Add(time.Microsecond)
	}
	change.StartAt = &next
	return c.prepare(change)
}

func (c *Calendar) applyChange(ctx context.Context, change *CronChange, first time.Time,
	before *CronSchedule, p *reservation,
) (committedChange, error) {
	var committed committedChange
	w, outcome, err := before.change(change, first, c.now(), c.opts.IDs)
	if err != nil {
		return committed, err
	}
	after := before
	if w != nil {
		if !c.cron.Enabled && !change.Disable && !change.System {
			return committed, errorx.FailedPrecondition(errorx.ReasonPreconditionFailed, "周期计划准入已关闭")
		}
		if err := c.saveChange(ctx, w, p); err != nil {
			return committed, err
		}
		after = w.Plan
		if w.Record != nil {
			committed.gap = w
		}
	}
	committed.response = after.result(outcome)
	return committed, c.cron.Audit.Change(ctx, before, after, change.Disable, outcome)
}

func (s *CronSchedule) result(outcome Outcome) CronResult {
	return CronResult{Outcome: outcome, Revision: s.Revision, Active: s.State == Active, NextAt: s.NextAt}
}

func (c *Calendar) saveChange(ctx context.Context, w *CronWrite, p *reservation) error {
	if w.CapacityDelta > 0 {
		ok, err := p.Take(ctx, c.opts.Quota)
		if err != nil {
			return err
		}
		if !ok {
			return QuotaError("pending_per_tenant", c.opts.Quota)
		}
	}
	return c.cron.Repo.SaveCron(ctx, []*CronWrite{w}, c.cron.Quota)
}

// QuotaError 统一近似总量与周期硬上限的错误元数据。
func QuotaError(quota string, limit int64) error {
	return errorx.ResourceExhausted(errorx.ReasonQuotaExceeded, "调度名额已满").
		WithMetadata("quota", quota, "limit", strconv.FormatInt(limit, 10))
}

func storeError(err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	if _, ok := errors.AsType[*errorx.Error](err); ok {
		return err
	}
	return ErrUnavailable.WithCause(err)
}
