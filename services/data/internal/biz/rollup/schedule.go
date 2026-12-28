package rollup

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/grant"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

// ErrConflict 是调度键、发生或修订冲突，不能直接重投覆盖远端决定。
var ErrConflict = errorx.Aborted(errorx.ReasonConflict, "汇总调度凭据冲突")

// Schedule 是租户计划的持久登记意图和一次对账租约。
type Schedule struct {
	TenantID, ID, RequestID                               uuid.UUID
	State                                                 string
	DesiredEnabled                                        bool
	Minute                                                int
	Revision, SettledSeq, WakeSeq, LeaseVersion, Attempts int64
	StartTime, ReconcileAt, LeaseUntil                    time.Time
}

// Expression 只根据预登记的 UTC 分钟生成小时计划。
func (s Schedule) Expression() string { return fmt.Sprintf("%d * * * *", s.Minute) }

// Due 判断是否需要登记、停用或核对决策前缀。
func (s Schedule) Due(now time.Time) bool {
	return s.State != "frozen" && s.Revision > 0 && (s.State == "registering" || s.State == "disabling" ||
		s.DesiredEnabled && (s.SettledSeq < s.WakeSeq || !s.ReconcileAt.After(now)))
}

// Occurrence 是到期提示或已定案的单条凭证。缺口按左闭右开，截断用闭序号区间存根。
type Occurrence struct {
	Seq, Revision, MissingEnd int64
	FireID                    uuid.UUID
	FireTime, GapEnd          time.Time
}

// ValidAt 检查计划的分钟和精确整分边界。
func ValidAt(t time.Time, minute int) bool {
	return !t.IsZero() && t.UTC().Minute() == minute && t.Second() == 0 && t.Nanosecond() == 0
}

// LastScheduled 求不晚于给定截止时刻的最后一个完整计划点。
func LastScheduled(now time.Time, minute int) time.Time {
	t := now.UTC().Truncate(time.Hour).Add(time.Duration(minute) * time.Minute)
	if t.After(now) {
		return t.Add(-time.Hour)
	}
	return t
}

// Sync 只包含本次已验证的连续前缀，More 触发下一短轮次。
type Sync struct {
	Occurrences []Occurrence
	More        bool
}

// Verify 防止远端缺页、乱序、伪造发生或缺口被误当作已处理。
func (s Schedule) Verify(sync Sync, now time.Time) (int64, error) {
	seq := s.SettledSeq
	for _, o := range sync.Occurrences {
		if o.Seq != seq+1 {
			return 0, ErrConflict
		}
		seq = o.Seq
		if o.MissingEnd != 0 {
			if o.MissingEnd < o.Seq || o.FireID != uuid.Nil {
				return 0, ErrConflict
			}
			seq = o.MissingEnd
			continue
		}
		if o.Revision <= 0 || o.Revision > s.Revision || !ValidAt(o.FireTime, s.Minute) || o.FireTime.After(now) {
			return 0, ErrConflict
		}
		if o.FireID == uuid.Nil {
			if !o.GapEnd.After(o.FireTime) || o.GapEnd.After(now.Add(time.Microsecond)) {
				return 0, ErrConflict
			}
		} else if o.FireID.Version() != 7 || !o.GapEnd.IsZero() {
			return 0, ErrConflict
		}
	}
	return seq, nil
}

// Backoff 将连续故障的恢复间隔限制在一分钟；抖动仅用于调度，不用于安全目的。
func Backoff(attempts int64) time.Duration {
	d := time.Second << min(max(attempts, 0), 6)
	return min(time.Minute, d+time.Duration(rand.Int64N(int64(d)/4))) //nolint:gosec // 仅用于调度抖动
}

// Coordinator 接口只允许以原调度修订和租约序号递交结果。
type Coordinator interface {
	ClaimSchedule(ctx context.Context, tenant uuid.UUID, allowEnabled bool) (Schedule, error)
	SettleSchedule(context.Context, Schedule, Sync, error) error
	EnablingPlan(context.Context, Schedule) (Plan, error)
	Counted(context.Context, Plan, int, string) error
	RetryCount(context.Context, Plan, bool) error
	Suspend(context.Context, Plan, string) error
	Arrange(context.Context, Schedule) error
}

// Cron 通过 scheduler 当前意图和已决发生历史工作，提示本身不触发计算。
type Cron interface {
	Sync(context.Context, Schedule) (Sync, error)
}

// Planner 在短事务之间进行授权、设备和调度 RPC。单次只推进一个计数页。
type Planner struct {
	Internal InternalGate
	Store    Coordinator
	Cron     Cron
	Access   grant.Service
	Clock    clock.Clock
}

// Reconcile 先以持久意图核对远端，再驱动启用和窗口安排。
func (p Planner) Reconcile(ctx context.Context, tenant uuid.UUID) error {
	s, err := p.Store.ClaimSchedule(ctx, tenant, p.Internal.includes(tenant))
	if err != nil || s.ID == uuid.Nil {
		return err
	}
	if s.TenantID != tenant {
		return biz.ErrPermissionDenied
	}
	if s.DesiredEnabled && !p.Internal.includes(tenant) {
		return nil
	}
	if err := p.settle(ctx, s); err != nil {
		return err
	}
	if !s.DesiredEnabled || s.State == "frozen" || !p.Internal.includes(tenant) {
		return nil
	}
	return p.arrange(ctx, s)
}

func (p Planner) settle(ctx context.Context, s Schedule) error {
	var sync Sync
	var err error
	if s.Due(p.Clock.Now()) {
		sync, err = p.Cron.Sync(ctx, s)
		if err == nil {
			_, err = s.Verify(sync, p.Clock.Now())
		}
	}
	if saveErr := p.Store.SettleSchedule(ctx, s, sync, err); saveErr != nil {
		return saveErr
	}
	return err
}

func (p Planner) arrange(ctx context.Context, s Schedule) error {
	plan, err := p.Store.EnablingPlan(ctx, s)
	if err != nil {
		return err
	}
	if plan.ID != uuid.Nil {
		if plan.Grant.TenantID != s.TenantID {
			return biz.ErrPermissionDenied
		}
		err = p.activate(ctx, plan)
	}
	if !p.Internal.includes(s.TenantID) {
		return err
	}
	// 启用中的单个产品故障不能阻断本租户其他已生效策略的补算与修复。
	return errors.Join(err, p.Store.Arrange(ctx, s))
}

func (p Planner) activate(ctx context.Context, plan Plan) error {
	ids, next, err := selectDevices(ctx, p.Access, plan, plan.CountToken, 1000)
	if errors.Is(err, biz.ErrPermissionDenied) {
		return p.Store.Suspend(ctx, plan, errorx.ReasonPermissionDenied)
	}
	if err != nil {
		if !p.Internal.includes(plan.Grant.TenantID) {
			return err
		}
		// 成员查询的令牌绑定了范围和强读版本。明确失效时必须清除累计值，
		// 下一轮从第一页重新核实。暂时故障只将当前策略排至队尾。
		restart := plan.CountToken != "" && errorx.IsCode(err, errorx.CodeInvalidArgument)
		return errors.Join(err, p.Store.RetryCount(ctx, plan, restart))
	}
	if !p.Internal.includes(plan.Grant.TenantID) {
		return nil
	}
	err = p.Store.Counted(ctx, plan, len(ids), next)
	if errors.Is(err, biz.ErrQuotaExceeded) {
		return p.Store.Suspend(ctx, plan, errorx.ReasonQuotaExceeded)
	}
	return err
}

func authorize(ctx context.Context, access grant.Service, plan Plan) error {
	if plan.Revision != plan.Grant.Version || plan.Grant.Version <= 0 || !plan.Grant.All() {
		return biz.ErrPermissionDenied
	}
	g, err := access.Check(ctx, "policy", plan.Grant)
	if err != nil {
		return err
	}
	if !g.All() {
		return biz.ErrPermissionDenied
	}
	return nil
}

func selectDevices(ctx context.Context, access grant.Service, plan Plan, token string, size int) ([]uuid.UUID,
	string, error,
) {
	if plan.Revision != plan.Grant.Version || plan.Grant.Version <= 0 || !plan.Grant.All() {
		return nil, "", biz.ErrPermissionDenied
	}
	var page query.TargetPage
	err := access.WithCurrent(ctx, "policy", plan.Grant, func(g grant.Snapshot) error {
		if !g.All() {
			return biz.ErrPermissionDenied
		}
		var err error
		page, err = access.Visibility.Select(ctx, g.Actor(), query.Selection{
			ProductKey: plan.ProductKey, PageSize: size, PageToken: token, Enumerate: true,
		})
		return err
	})
	if err != nil {
		return nil, "", err
	}
	if len(page.Items) > size || page.Next != "" && (page.Next == token || len(page.Items) == 0) {
		return nil, "", biz.ErrUnavailable
	}
	ids := make([]uuid.UUID, len(page.Items))
	for i, d := range page.Items {
		if d.ProductID != plan.ProductID || d.DeviceID == uuid.Nil {
			return nil, "", biz.ErrUnavailable
		}
		ids[i] = d.DeviceID
	}
	SortIDs(ids)
	if len(slices.Compact(ids)) != len(ids) {
		return nil, "", biz.ErrUnavailable
	}
	return ids, page.Next, nil
}

// SortIDs 固定采用 UUID 原始字节序。
func SortIDs(ids []uuid.UUID) {
	slices.SortFunc(ids, func(a, b uuid.UUID) int { return bytes.Compare(a[:], b[:]) })
}

// Target 只登记完整窗口。计划时刻和事故序号分别取大。
type Target struct {
	Granularity   string
	Start, FireAt time.Time
}

// Advance 给最近三个小时及零点两个日窗预留名额，剩余名额自已安排连续边界补齐历史。
func (p Plan) Advance(fire time.Time) (targets []Target, hours, days time.Time) {
	h := fire.UTC().Truncate(time.Hour)
	d := h.Truncate(24 * time.Hour)
	targets, hours = advance(targets, "hour", time.Hour, 24, 3, p.HourStart, p.HourThrough, h, fire)
	recentDays := 0
	// 对账可能一次带回零点和后续多次发生。当天尚未安排时仍要刷新两个日窗。
	if h.Equal(d) || p.DayThrough.Before(d) {
		recentDays = 2
	}
	targets, days = advance(targets, "day", 24*time.Hour, 2, recentDays, p.DayStart, p.DayThrough, d, fire)
	return targets, hours, days
}

func advance(out []Target, grain string, step time.Duration, budget, recent int, start, cursor, end,
	fire time.Time,
) ([]Target, time.Time) {
	if start.IsZero() || end.Before(start) {
		return out, cursor
	}
	if cursor.Before(start) {
		cursor = start
	}
	latest := end.Add(-time.Duration(recent) * step)
	if latest.Before(start) {
		latest = start
	}
	for t := latest; t.Before(end); t = t.Add(step) {
		out = append(out, Target{grain, t, fire})
		budget--
	}
	for cursor.Before(latest) && budget > 0 {
		out = append(out, Target{grain, cursor, fire})
		cursor = cursor.Add(step)
		budget--
	}
	if !cursor.Before(latest) && cursor.Before(end) {
		cursor = end
	}
	return out, cursor
}

// Backfill 用一次完整名额只填历史连续边界，不额外刷新近期结果。
func (p Plan) Backfill(fire time.Time) (targets []Target, hours, days time.Time) {
	h := fire.UTC().Truncate(time.Hour)
	targets, hours = advance(targets, "hour", time.Hour, 24, 0, p.HourStart, p.HourThrough, h, fire)
	targets, days = advance(targets, "day", 24*time.Hour, 2, 0, p.DayStart, p.DayThrough,
		h.Truncate(24*time.Hour), fire)
	return targets, hours, days
}
