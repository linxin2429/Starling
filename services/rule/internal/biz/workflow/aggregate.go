package workflow

import (
	"cmp"
	"context"
	"strconv"
	"time"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/services/rule/internal/observe"
)

// ScheduleSpec 是固定计划与成员，重新查询时不得变更。
type ScheduleSpec struct {
	RuleID, BindingID, VersionID, ProductID      string
	BindingRevision, ScopeRevision, ModelVersion int64
	Grant                                        Grant
	Members                                      []Member
	Trigger                                      ruleengine.Trigger
}

// Cron 通过固定请求 ID 登记，按连续前缀核实发生流水。
type Cron struct {
	ScheduleSpec
	TenantID, ID, RequestID   string
	Revision, Sequence, Lease int64
	Enabled, Installed        bool
	Start                     time.Time
	Payload                   []byte
}

// CronEvent 是计划项或不可恢复的缺口。缺口不能被当作发生记录。
type CronEvent struct {
	Sequence, Revision       int64
	ID, Reason               string
	FireAt, GapStart, GapEnd time.Time
}

// CronPage 一次核实从已保存序号开始的连续一页。
type CronPage struct {
	Events  []CronEvent
	Through int64
	Missing bool
	Next    time.Time
}

// Occurrence 表示原始发生和至多一个读取页或已封闭值的结算批次。
// 更正与首轮共享相同窗口和对象，但 read_id 与 request_id 必须不同。
type Occurrence struct {
	ScheduleSpec
	TenantID, ID, CronID, Status      string
	Lease, Sequence, Revision         int64
	FireAt, Start, End, Deadline      time.Time
	ReadID, RequestID, PageID, TaskID string
	Correction                        bool
	Initiator                         Grant
	Devices                           []string
	Values                            []AggregateValue
	Position                          int
}

// AggregateValue 含原请求顺序和可验证统计结果。EMPTY 必须保留，不能按零值建立基线。
type AggregateValue struct {
	DeviceID, Quality string
	Position          int
	SampleCount       int64
	Value             ruleengine.Value
	QueryTime         time.Time
}

// ReadPage 仅在全部身份与结果已校验后方可落地，不允许保存半页。
type ReadPage struct {
	Values     []AggregateValue
	DeferUntil time.Time
	Reason     string
}

// Aggregates 是 data 提供的受控读取端口。
type Aggregates interface {
	Read(ctx context.Context, o Occurrence) ([]AggregateValue, error)
}

// AggregateStore 将计划核对、分片读取与业务结算分阶段提交。每一步均受租约约束。
type AggregateStore interface {
	ClaimCron(ctx context.Context, tenantID string) (Cron, bool, error)
	Installed(ctx context.Context, c Cron, next time.Time) error
	RecordOccurrences(ctx context.Context, c Cron, p CronPage) error
	ClaimOccurrence(ctx context.Context, tenantID string) (Occurrence, bool, error)
	SavePage(ctx context.Context, o Occurrence, p ReadPage) error
	CompleteOccurrence(ctx context.Context, o Occurrence, status, reason string) error
	RecomputeTarget(ctx context.Context, r RecomputeRequest) (Occurrence, error)
	StartCorrection(ctx context.Context, o Occurrence, r RecomputeRequest) (string, error)
	Differences(ctx context.Context, tenantID, taskID, actorID, afterID string, limit int) ([]Difference, error)
}

// TickCron 只在生效后登记，先后到达的通知均由同一权威流水裁决。
func (e *Engine) TickCron(ctx context.Context, tenantID string) (bool, error) {
	c, ok, err := e.Store.ClaimCron(ctx, tenantID)
	if err != nil || !ok {
		return false, err
	}
	if c.Enabled && !c.Installed && !e.enabled(tenantID) {
		return false, nil
	}
	if !c.Installed {
		next, regErr := e.Scheduler.Install(ctx, c)
		if regErr != nil {
			return true, regErr
		}
		return true, e.Store.Installed(ctx, c, next)
	}
	page, err := e.Scheduler.Occurrences(ctx, c)
	if err != nil {
		return true, err
	}
	if page.Missing || page.Through < c.Sequence {
		page.Missing = true
		e.Metrics.Blocked(ctx, observe.CronHistoryGap)
	} else if err := validatePage(c, page); err != nil {
		return true, err
	}
	return true, e.Store.RecordOccurrences(ctx, c, page)
}

func validatePage(c Cron, page CronPage) error {
	seq := c.Sequence
	if page.Through > seq && len(page.Events) == 0 {
		return unknown("计划流水整页缺失")
	}
	for _, p := range page.Events {
		seq++
		if seq != p.Sequence || p.Revision < 1 || p.Revision > c.Revision || seq > page.Through {
			return unknown("计划流水缺号或计划修订不匹配")
		}
		if p.Reason == "" {
			if !validID(p.ID) || p.FireAt.IsZero() || p.FireAt.Nanosecond() != 0 {
				return unknown("计划流水缺少可信发生时刻")
			}
		} else if p.GapStart.IsZero() || p.GapEnd.Before(p.GapStart) || p.ID != "" {
			return unknown("计划缺口区间无效")
		}
	}
	return nil
}

// TickOccurrence 首轮只有全部读取页可信后才产生按设备隔离的输入。
// 每个设备通过原发生记录与位置派生稳定 MID，崩溃可跳过已提交项。
func (e *Engine) TickOccurrence(ctx context.Context, tenantID string) (bool, error) {
	o, ok, err := e.Store.ClaimOccurrence(ctx, tenantID)
	if err != nil || !ok {
		return false, err
	}
	return true, e.occurrence(ctx, o)
}

func (e *Engine) occurrence(ctx context.Context, o Occurrence) error {
	if !e.Clock.Now().Before(o.Deadline) {
		return e.Store.CompleteOccurrence(ctx, o, Expired, "OCCURRENCE_EXPIRED")
	}
	if o.PageID != "" {
		p, err := e.PrepareRead(ctx, o)
		if errorx.IsReason(err, "DATA_COVERAGE_INCOMPLETE") {
			return e.Store.CompleteOccurrence(ctx, o, Unknown, "DATA_COVERAGE_INCOMPLETE")
		}
		if errorx.IsCode(err, errorx.CodePermissionDenied) {
			return e.Store.CompleteOccurrence(ctx, o, Canceled, "GRANT_REVOKED")
		}
		if err != nil {
			return err
		}
		return e.Store.SavePage(ctx, o, p)
	}
	if err := e.RecheckOccurrence(ctx, o); err != nil {
		if errorx.IsCode(err, errorx.CodePermissionDenied) {
			return e.Store.CompleteOccurrence(ctx, o, Canceled, "GRANT_REVOKED")
		}
		return err
	}
	for idx := range o.Values {
		r := o.Values[idx]
		in, err := observation(o, r)
		if err != nil {
			return err
		}
		if _, err = e.Process(ctx, in); err != nil {
			return err
		}
	}
	return e.Store.CompleteOccurrence(ctx, o, Succeeded, "")
}

func observation(o Occurrence, v AggregateValue) (Input, error) {
	mid, err := idgen.Parse(o.ID)
	if err != nil || o.Correction || v.Position < 1 || v.Position > 1_000_000 {
		return Input{}, invalid("计划发生定位非法")
	}
	o.Position = v.Position
	in := Input{
		Consumer: "rule-cron", RuleID: o.RuleID, VersionID: o.VersionID, Revision: o.BindingRevision,
		ObjectType: "DEVICE", Occurrence: &o,
		Envelope: ruleengine.Envelope{
			TenantID: o.TenantID, ProductID: o.ProductID, DeviceID: v.DeviceID, ObjectID: cmp.Or(v.DeviceID,
				o.BindingID),
			BindingID: o.BindingID, Source: o.Trigger.Kind, MID: idgen.Derive(mid, uint32(v.Position)).String(),
			RootMID: o.ID, EventTime: o.FireAt, ReceiveTime: o.FireAt,
		},
	}
	if v.DeviceID == "" {
		in.ObjectType = "BINDING"
	}
	if o.Trigger.Kind == ruleengine.Aggregate {
		ev := &in.Envelope
		ev.WindowStart, ev.WindowEnd = o.Start, o.End
		ev.SampleCount, ev.Quality = v.SampleCount, v.Quality
		ev.Complete = v.Quality == "OK" && v.SampleCount >= o.Trigger.Aggregate.MinSamples
		ev.Fields = map[string]ruleengine.Reading{o.Trigger.Aggregate.PropertyID: {
			Value: v.Value, SampleTime: o.End, Complete: ev.Complete, Proven: ev.Complete, Eligible: ev.Complete,
			ModelVersion: o.ModelVersion,
		}}
	}
	in.Digest, err = digest(in.Envelope)
	return in, err
}

// PrepareRead 在事务外强复核授权并读取完整一页。进度屏障待定以延后结果返回。
func (e *Engine) PrepareRead(ctx context.Context, o Occurrence) (ReadPage, error) {
	if len(o.Devices) < 1 || len(o.Devices) > 100 || o.Start.IsZero() || !o.End.After(o.Start) ||
		!e.Clock.Now().Before(o.Deadline) {
		return ReadPage{}, invalid("聚合窗口或目标分页无效")
	}
	if err := e.RecheckOccurrence(ctx, o); err != nil {
		return ReadPage{}, err
	}
	values, err := e.Aggregates.Read(ctx, o)
	if errorx.IsReason(err, "DATA_INGEST_PENDING") {
		timeout := retryAfter(err)
		return ReadPage{DeferUntil: earlier(o.Deadline, e.Clock.Now().Add(timeout)), Reason: "DATA_INGEST_PENDING"}, nil
	}
	if err != nil {
		return ReadPage{}, err
	}
	if len(values) != len(o.Devices) {
		return ReadPage{}, unknown("聚合读取缺页")
	}
	for i := range values {
		v := values[i]
		if v.DeviceID != o.Devices[i] || v.QueryTime.Before(o.End) || !validAggregate(v) {
			return ReadPage{}, unknown("聚合结果与原设备集或窗口不匹配")
		}
		values[i].Position = o.Position + i
	}
	return ReadPage{Values: values}, nil
}

func validAggregate(v AggregateValue) bool {
	if v.Quality == "EMPTY" {
		return v.SampleCount == 0
	}
	return v.Quality == "OK" && v.SampleCount > 0 && v.Value.Valid() && (v.Value.Type == ruleengine.Int ||
		v.Value.Type == ruleengine.Double)
}

func retryAfter(err error) time.Duration {
	value := errorx.From(err).Metadata()["retry_after"]
	d, e := time.ParseDuration(value)
	if e != nil {
		seconds, parseErr := strconv.ParseInt(value, 10, 32)
		if parseErr != nil {
			return 5 * time.Second
		}
		d = time.Duration(seconds) * time.Second
	}
	return min(time.Hour, max(time.Second, d))
}

// RecheckOccurrence 在读取分片和发布全轮结果前复核原权限及当前成员段。
func (e *Engine) RecheckOccurrence(ctx context.Context, o Occurrence) error {
	if !e.enabled(o.TenantID) {
		return forbidden()
	}
	until, err := e.Catalog.Authorize(ctx, Dispatch{
		TenantID: o.TenantID, RuleID: o.RuleID, BindingID: o.BindingID, VersionID: o.VersionID,
		BindingRevision: o.BindingRevision, ScopeRevision: o.ScopeRevision, Kind: string(o.Trigger.Kind),
		Grant: o.Grant, Initiator: o.Initiator, Members: o.Members, ProductID: o.ProductID, InputMID: o.ID,
		EventTime: o.FireAt,
		Deadline:  o.Deadline,
	})
	if err != nil {
		return err
	}
	if !e.Clock.Now().Before(until) {
		return forbidden()
	}
	return nil
}

// Recompute 校验原轮与发起者，创建独立任务并持久固定新读取身份。
func (e *Engine) Recompute(ctx context.Context, r RecomputeRequest) (string, error) {
	if !validID(r.TenantID) || !validID(r.RuleID) || !validID(r.BindingID) || !validID(r.OccurrenceID) ||
		!validID(r.RequestID) || !validID(r.ActorID) || r.Reason == "" || r.ExpectedRevision < 1 {
		return "", invalid("更正请求身份或理由无效")
	}
	o, err := e.Store.RecomputeTarget(ctx, r)
	if err != nil {
		return "", err
	}
	o.Correction, o.Initiator = true, r.Grant
	o.Deadline = earlier(e.Clock.Now().Add(24*time.Hour), o.FireAt.Add(30*24*time.Hour))
	if !e.Clock.Now().Before(o.Deadline) {
		return "", errorx.FailedPrecondition("RULE_OCCURRENCE_EXPIRED", "原计划超出更正期限")
	}
	if err := e.RecheckOccurrence(ctx, o); err != nil {
		return "", err
	}
	return e.Store.StartCorrection(ctx, o, r)
}

// ListDifferences 只查询完整发布的更正，按设备 ID 分页。
func (e *Engine) ListDifferences(
	ctx context.Context, tenantID, taskID, actorID, afterID string, limit int,
) ([]Difference, error) {
	if !validID(tenantID) || !validID(taskID) || !validID(actorID) || limit < 1 || limit > 101 || afterID != "" &&
		!validID(afterID) {
		return nil, invalid("更正查询范围非法")
	}
	return e.Store.Differences(ctx, tenantID, taskID, actorID, afterID, limit)
}
