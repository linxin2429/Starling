package biz

import (
	"bytes"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/cronexpr"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
)

// CronState 是当前修订状态。旧修订已经决定的快照不受状态变化影响。
type CronState string

const (
	// Active 允许按下一时刻做出决定。
	Active CronState = "active"
	// Disabled 保留修订水位，不再生成新触发。
	Disabled CronState = "disabled"
	// Blocked 需要恢复日历或以更高修订替换，仍占用名额。
	Blocked CronState = "blocked"
	// DisableSucceeded 表示本次停用写入了更高的停用水位，或从活动状态切换为停用。
	DisableSucceeded Outcome = "disabled"
	// CronKind 表示业务周期计划，仅内部调度器能够派发。
	CronKind = "cron"
	// InspectionKind 表示部署内置的固定巡检。
	InspectionKind = "orphan_check"
)

// Policy 描述发生漏点时允许投递最近一个计划点的条件。
type Policy string

const (
	// Skip 只允许最近一次延迟不足一分钟。
	Skip Policy = "skip"
	// Latest 允许最近一次延迟不超过 24 小时。
	Latest Policy = "latest"
)

// GapReason 是一段未投递区间的确定原因。
type GapReason string

const (
	// Skipped 表示被普通场景跳过。
	Skipped GapReason = "skipped"
	// Coalesced 表示已合并到最近一个点。
	Coalesced GapReason = "coalesced"
	// Expired 表示已超过补跑期限。
	Expired GapReason = "expired"
	// GapReplaced 表示修订切换前未决定的旧点。
	GapReplaced GapReason = "replaced"
	// GapDisabled 表示停用前未决定的旧点。
	GapDisabled GapReason = "disabled"
)

// CronKey 区分业务键与内置巡检。后者只能从编译期固定的系统计划创建。
type CronKey struct {
	TenantID    uuid.UUID
	Owner, Name string
	System      bool
}

// Kind 返回投递时的固定种类。
func (k CronKey) Kind() string {
	if k.System {
		return InspectionKind
	}
	return CronKind
}

// Shard 保持与一次性定时器相同的分片算法。
func (k CronKey) Shard() int {
	return (Key{Kind: k.Kind(), Name: k.Name}).Shard(k.Owner, k.TenantID)
}

// Definition 固化生效时刻、日历版本与引用。停用墓碑保留最近一次 StartAt。
type Definition struct {
	Revision                          int64
	Expression, TimeZone, TZDBVersion string
	Policy                            Policy
	StartAt                           *time.Time
	Payload                           []byte
	TraceParent                       string
}

// CronChange 是一条完整替换或条件停用命令。停用时 Revision 为取消上界。
type CronChange struct {
	CronKey
	Definition
	Disable   bool
	RequestID uuid.UUID
}

// CronResult 记录变更提交时的水位。重试原请求只能重放该结果。
type CronResult struct {
	Outcome  Outcome
	Revision int64
	Active   bool
	NextAt   *time.Time
}

// CronSchedule 对应持久定义及加锁后读出的游标。待发与下一未决定时刻独立。
type CronSchedule struct {
	CronKey
	Definition
	ID                  uuid.UUID
	State               CronState
	Fault               string
	ScheduledAt         time.Time
	CursorID            uuid.UUID
	LastSeq, SettledSeq int64
	NextAt              *time.Time
	Pending             *Snapshot
}

// Snapshot 固定一次发生的所有发布输入。重试只能改变 RetryAt 和 Attempts。
type Snapshot struct {
	ID                             uuid.UUID
	Seq, Revision                  int64
	FireAt, ScheduledAt, DecidedAt time.Time
	Payload                        []byte
	TraceParent, TZDBVersion       string
	Offset                         int
	RetryAt                        time.Time
	Attempts                       int
}

// Occurrence 是一条不可变的终态记录。Reason 为空表示已发布，否则 From 到 To 是左闭右开缺口。
type Occurrence struct {
	ID                                          uuid.UUID
	Seq, Revision                               int64
	TZDBVersion                                 string
	DecidedAt, ScheduledAt, FireAt, PublishedAt time.Time
	Offset                                      int
	Reason                                      GapReason
	From, To                                    time.Time
}

// Held 表示该业务键是否占用一个精确名额，停用但仍有待发的键不能释放。
func (s *CronSchedule) Held() bool {
	return s != nil && !s.System && (s.State != Disabled || s.Pending != nil)
}

// CronWrite 是一次事务写回的最小单元，定义、游标、名额和终态要么一起提交，要么一起撤销。
type CronWrite struct {
	Plan                     *CronSchedule
	Create, UpdateDefinition bool
	CapacityDelta            int
	Record                   *Occurrence
	At                       time.Time
	Actor                    string
	GapPolicy                Policy
}

func conflict(revision int64) error {
	return errorx.Aborted("CRON_REVISION_CONFLICT", "日历修订内容不一致或生效时间未前进").
		WithMetadata("current_revision", strconv.FormatInt(revision, 10))
}

func (s *CronSchedule) classify(c *CronChange) (Outcome, error) {
	if s == nil {
		if c.Disable {
			return DisableSucceeded, nil
		}
		return Created, nil
	}
	if c.Disable {
		switch {
		case s.Revision > c.Revision:
			return KeptNewer, nil
		case s.Revision == c.Revision && s.State == Disabled:
			return Unchanged, nil
		default:
			return DisableSucceeded, nil
		}
	}
	if c.Revision < s.Revision || (c.Revision == s.Revision && s.State == Disabled) {
		return Superseded, nil
	}
	if c.Revision == s.Revision {
		if !s.same(c) {
			return "", conflict(s.Revision)
		}
		return Unchanged, nil
	}
	if s.StartAt != nil && !c.StartAt.After(*s.StartAt) {
		return "", conflict(s.Revision)
	}
	return Replaced, nil
}

func (s *CronSchedule) same(c *CronChange) bool {
	return s.StartAt != nil && s.StartAt.Equal(*c.StartAt) && s.Expression == c.Expression &&
		s.TimeZone == c.TimeZone && s.TZDBVersion == c.TZDBVersion && s.Policy == c.Policy &&
		bytes.Equal(s.Payload, c.Payload)
}

func (s *CronSchedule) change(c *CronChange, first, now time.Time,
	ids idgen.Generator,
) (*CronWrite, Outcome, error) {
	result, err := s.classify(c)
	if err != nil || (result != Created && result != Replaced && result != DisableSucceeded) {
		return nil, result, err
	}
	var plan CronSchedule
	if s == nil {
		plan = CronSchedule{CronKey: c.CronKey, ID: ids.New(), CursorID: ids.New()}
	} else {
		plan = *s
	}
	write := &CronWrite{Plan: &plan, Create: s == nil, UpdateDefinition: true, At: now, Actor: c.Owner}
	if c.System {
		write.Actor = "scheduler"
	}
	if plan.NextAt != nil && !plan.NextAt.After(now) {
		reason := GapReplaced
		if c.Disable {
			reason = GapDisabled
		}
		if plan.LastSeq == math.MaxInt64 {
			return nil, "", exhaustedSequence()
		}
		write.GapPolicy = plan.Policy
		write.Record = plan.gap(ids.New(), now, now.Add(time.Microsecond), reason)
	}
	if c.Disable {
		plan.State, plan.NextAt, plan.ScheduledAt = Disabled, nil, time.Time{}
		plan.Definition = Definition{Revision: c.Revision, StartAt: plan.StartAt}
	} else {
		plan.State, plan.NextAt, plan.ScheduledAt = Active, &first, now
		plan.Definition = c.Definition
		plan.Payload = bytes.Clone(c.Payload)
	}
	plan.Fault = ""
	write.capacity(s)
	return write, result, nil
}

func exhaustedSequence() error {
	return errorx.FailedPrecondition(errorx.ReasonPreconditionFailed, "计划流水号已耗尽，需停用并迁移到新键")
}

func (w *CronWrite) capacity(before *CronSchedule) {
	if w.Plan.Held() != before.Held() {
		w.CapacityDelta = 1
		if before.Held() {
			w.CapacityDelta = -1
		}
	}
}

func (s *CronSchedule) gap(id uuid.UUID, now, end time.Time, reason GapReason) *Occurrence {
	s.LastSeq++
	if s.Pending == nil {
		s.SettledSeq = s.LastSeq
	}
	return &Occurrence{
		ID: id, Seq: s.LastSeq, Revision: s.Revision, TZDBVersion: s.TZDBVersion,
		DecidedAt: now, From: *s.NextAt, To: end, Reason: reason,
	}
}

// planWindow 只比较最后一个点和决策时刻，宕机时间再长也只产生一段缺口及至多一个待发。
func (s *CronSchedule) planWindow(last, now time.Time) (bool, GapReason, time.Time) {
	delay := now.Sub(last)
	if s.Policy == Latest {
		if delay > Retention {
			return false, Expired, last.Add(time.Microsecond)
		}
		return true, Coalesced, last
	}
	if delay >= time.Minute {
		return false, Skipped, last.Add(time.Microsecond)
	}
	return true, Skipped, last
}

func (s *CronSchedule) block(now time.Time, fault string) *CronWrite {
	p := *s
	p.State, p.NextAt, p.Fault = Blocked, nil, fault
	return &CronWrite{Plan: &p, UpdateDefinition: true, At: now, Actor: "scheduler"}
}

// 在持锁前按只读快照求出覆盖 now 的相邻两个时刻。锁内检查同修订同起点、
// 游标位置和决策区间，过期或不一致时重新求解。确定性错误只在锁内复核后生效。
type pointPreview struct {
	revision      int64
	start, cursor time.Time
	last, next    time.Time
	offset        int
	fault         string
}

func (p pointPreview) covers(s *CronSchedule, now time.Time) bool {
	return p.fault == "" && s.Revision == p.revision && s.StartAt != nil && s.StartAt.Equal(p.start) &&
		s.NextAt != nil && s.NextAt.Equal(p.cursor) && !now.Before(p.last) && now.Before(p.next)
}

func (s *CronSchedule) preview(c *cronexpr.Catalog, now time.Time) pointPreview {
	if s.State != Active || s.NextAt == nil || s.StartAt == nil || s.Pending != nil || s.NextAt.After(now) {
		return pointPreview{fault: "CALENDAR_INCONSISTENT"}
	}
	schedule, err := c.Parse(s.Expression, s.TimeZone, s.TZDBVersion)
	if err != nil {
		return pointPreview{fault: "CALENDAR_INVALID"}
	}
	last, err := schedule.AtOrBefore(now)
	if err != nil || last.Before(*s.NextAt) {
		return pointPreview{fault: "CALENDAR_INCONSISTENT"}
	}
	next, err := schedule.Next(now)
	if err != nil {
		return pointPreview{fault: "CALENDAR_EXHAUSTED"}
	}
	return pointPreview{
		revision: s.Revision, start: *s.StartAt, cursor: *s.NextAt,
		last: last, next: next, offset: schedule.UTCOffset(last),
	}
}

func (s *CronSchedule) decide(c *cronexpr.Catalog, preview pointPreview, now time.Time,
	ids idgen.Generator,
) *CronWrite {
	if s.Pending != nil || s.State != Active || s.NextAt == nil || s.NextAt.After(now) {
		return nil
	}
	if !preview.covers(s, now) {
		preview = s.preview(c, now)
	}
	if preview.fault != "" {
		return s.block(now, preview.fault)
	}
	last, next := preview.last, preview.next
	publish, reason, end := s.planWindow(last, now)
	hasGap := s.NextAt.Before(end)
	if s.LastSeq == math.MaxInt64 || (publish && hasGap && s.LastSeq == math.MaxInt64-1) {
		return s.block(now, "SEQUENCE_EXHAUSTED")
	}
	p := *s
	w := &CronWrite{Plan: &p, At: now, Actor: "scheduler"}
	if hasGap {
		w.GapPolicy = p.Policy
		w.Record = p.gap(ids.New(), now, end, reason)
	}
	if publish {
		p.LastSeq++
		p.Pending = &Snapshot{
			ID: ids.New(), Seq: p.LastSeq, Revision: s.Revision, FireAt: last, ScheduledAt: s.ScheduledAt,
			DecidedAt: now, Payload: s.Payload, TraceParent: s.TraceParent, TZDBVersion: s.TZDBVersion,
			Offset: preview.offset, RetryAt: now,
		}
	}
	p.NextAt = &next
	return w
}

func (s *CronSchedule) delivery() *Timer {
	p := s.Pending
	t := &Timer{
		ID: s.ID, TenantID: s.TenantID, Owner: s.Owner, Key: Key{Kind: s.Kind(), Name: s.Name}, Shard: s.Shard(),
		FireID: p.ID, FireAt: p.FireAt, ScheduledAt: p.ScheduledAt, TraceParent: p.TraceParent, Payload: p.Payload,
		Version: p.Seq, CronRevision: p.Revision, State: Pending,
	}
	if s.System {
		y, m, d := p.FireAt.UTC().Date()
		t.Version, t.CronRevision = int64(y*10000+int(m)*100+d), 0
	}
	return t
}

// CronAck 标识一次待发的回执，同时匹配序号与发生 ID，忽略旧持有者的晚到结果。
type CronAck struct {
	ScheduleID, PendingID uuid.UUID
	Seq                   int64
	Published             bool
	At                    time.Time
}

func (s *CronSchedule) confirm(ack CronAck, now time.Time) *CronWrite {
	p := s.Pending
	if s.ID != ack.ScheduleID || p == nil || p.ID != ack.PendingID || p.Seq != ack.Seq {
		return nil
	}
	updated := *s
	w := &CronWrite{Plan: &updated, Actor: "scheduler", At: now}
	if !ack.Published {
		retry := *p
		retry.RetryAt = now.Add(backoff(min(5, p.Attempts))).Truncate(time.Microsecond)
		if retry.Attempts < math.MaxInt {
			retry.Attempts++
		}
		updated.Pending = &retry
		return w
	}
	updated.Pending, updated.SettledSeq = nil, updated.LastSeq
	w.Record = &Occurrence{
		ID: p.ID, Seq: p.Seq, Revision: p.Revision, DecidedAt: p.DecidedAt, TZDBVersion: p.TZDBVersion,
		FireAt: p.FireAt, ScheduledAt: p.ScheduledAt, PublishedAt: ack.At, Offset: p.Offset,
	}
	w.capacity(s)
	return w
}

func fixedCalendar(owner string, minute int, tenant uuid.UUID, now time.Time) CronChange {
	return CronChange{
		CronKey: CronKey{TenantID: tenant, Owner: owner, Name: InspectionKind, System: true},
		Definition: Definition{
			Revision: 1, Expression: fmt.Sprintf("%d 2 * * *", minute), TimeZone: "UTC", TZDBVersion: "UTC",
			Policy: Latest, StartAt: new(now.UTC().Truncate(24 * time.Hour)),
		},
	}
}
