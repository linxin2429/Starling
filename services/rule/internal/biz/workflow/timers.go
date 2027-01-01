package workflow

import (
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"time"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/ruleengine"
)

// 计时意图与平台调度器状态分离。LOOKUP 只能核实，不能产生新的业务截止。
const (
	Register   = "REGISTER"
	Cancel     = "CANCEL"
	Lookup     = "LOOKUP"
	Settle     = "SETTLE"
	Activate   = "ACTIVATE"
	Blocked    = "BLOCKED"
	Registered = "REGISTERED"
	Settled    = "SETTLED"
	// TimerProofExpired 表示已超过定时器保留期，仍缺少原代次的可信发布证据。
	TimerProofExpired = "TIMER_PROOF_EXPIRED"
)

// Wake 由本地事务冻结，外来通知仅提供版本对应的到期证明。
type Wake struct {
	WaitView
	SourceCut                             uint64
	SourceRawCut, SourceLogCut            *uint64
	TenantID, RuleID, DeviceID, ProductID string
	Source                                ruleengine.Source
	Operation                             string
	IntentID                              string
	Lease                                 int64
	Payload                               []byte
}

// PayloadBytes 仅编码不可变定位和校验材料，禁止在定时器携带明文输入、授权或投递地址。
func (w Wake) PayloadBytes() ([]byte, error) {
	ref := struct {
		Epoch, NodeID, ActionID string
		Version                 int64
	}{w.StateEpoch, w.NodeID, w.ActionID, w.Generation}
	return json.Marshal(ref, json.Deterministic(true))
}

// TimerProof 用于将通知与登记回包、权威 GetTimer 交叉核实。
type TimerProof struct {
	CronRevision                       int64
	TenantID, Kind, ID, FireID, Status string
	Generation                         int64
	FireAt                             time.Time
	PayloadDigest                      [32]byte
	MID                                string
	Digest                             [32]byte
}

// TimerStore 与决定共用同一检查点。完成等待必须原子消费原代次。
type TimerStore interface {
	Schedule(ctx context.Context, b Binding, at time.Time, enabled bool) error
	ObserveTimer(ctx context.Context, p TimerProof) error
	ClaimTimers(ctx context.Context, tenantID, op string, limit int) ([]Wake, error)
	ApplyTimer(ctx context.Context, w Wake, p TimerProof, status, reason string, next time.Time) error
	FinishDelay(ctx context.Context, w Wake) error
	Inspect(ctx context.Context, tenantID string, at time.Time) error
}

// Scheduler 是只在数据库事务外使用的调度器接口。
type Scheduler interface {
	Timers(ctx context.Context, ws []Wake, cancel bool) ([]TimerProof, error)
	Timer(ctx context.Context, w Wake) (TimerProof, error)
	Install(ctx context.Context, c Cron) (time.Time, error)
	Occurrences(ctx context.Context, c Cron) (CronPage, error)
}

// Schedule 在目录切换事务中创建或停止缺报激活、cron 及聚合计划。
func (e *Engine) Schedule(ctx context.Context, b Binding, at time.Time, enabled bool) error {
	if !validID(b.BindingID) || !validID(b.TenantID) || !validID(b.RuleID) || b.BindingRevision <= 0 || at.IsZero() {
		return invalid("计划缺少受托绑定或生效时刻")
	}
	if enabled && !e.enabled(b.TenantID) {
		return forbidden()
	}
	return e.Store.Schedule(ctx, b, at.UTC(), enabled)
}

// ObserveTimer 先保留通知，存储层只允许同一登记证明放行。
func (e *Engine) ObserveTimer(ctx context.Context, p TimerProof) error {
	if !validID(p.TenantID) || !validID(p.FireID) || p.Generation <= 0 || p.FireAt.IsZero() || p.MID != p.FireID {
		return invalid("定时器通知身份非法")
	}
	switch p.Kind {
	case "orphan_check":
		if p.ID != "orphan_check" || p.PayloadDigest != sha256.Sum256(nil) {
			return invalid("巡检通知异常")
		}
	case "wait", "delay", "cron":
		if !validID(p.ID) {
			return invalid("定时器键非法")
		}
	default:
		return invalid("定时器类型非法")
	}
	if p.FireAt.After(e.Clock.Now()) {
		return unknown("尚未到原计划时刻")
	}
	e.Metrics.Late(ctx, "timer", max(0, e.Clock.Since(p.FireAt)))
	return e.Store.ObserveTimer(ctx, p)
}

// TickTimers 按租户和操作分池，RPC 结束后逐个核实，单个无效结果不会推进其余项的版本。
func (e *Engine) TickTimers(ctx context.Context, tenantID, op string, limit int) (int, error) {
	ws, err := e.Store.ClaimTimers(ctx, tenantID, op, min(500, limit))
	if err != nil || len(ws) == 0 {
		return 0, err
	}
	if op == Register || op == Cancel {
		return len(ws), e.installTimers(ctx, ws, op == Cancel)
	}
	var failures []error
	for i := range ws {
		if err = e.tickTimer(ctx, ws[i]); err != nil {
			failures = append(failures, err)
		}
	}
	return len(ws), errors.Join(failures...)
}

func (e *Engine) installTimers(ctx context.Context, ws []Wake, cancel bool) error {
	ps, err := e.Scheduler.Timers(ctx, ws, cancel)
	if err != nil {
		return err
	}
	if len(ps) != len(ws) {
		return unknown("批量定时器登记响应项数异常")
	}
	var errs []error
	for i := range ps {
		p := ps[i]
		w := ws[i]
		status, next, reason := timerOutcome(w, p, cancel, e.Clock.Now())
		if err = e.Store.ApplyTimer(ctx, w, p, status, reason, next); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func timerOutcome(w Wake, p TimerProof, cancel bool, now time.Time) (string, time.Time, string) {
	if cancel {
		switch p.Status {
		case Canceled, "NOT_FOUND", "KEPT_NEWER":
			return Canceled, time.Time{}, ""
		default:
			return Cancel, now.Add(time.Second), p.Status
		}
	}
	switch p.Status {
	case "CREATED", "UNCHANGED", "REPLACED":
		if w.Generation == p.Generation && validID(p.FireID) {
			return Registered, w.FireAt.Add(5 * time.Second), ""
		}
	case "QUOTA_EXCEEDED":
		return Register, now.Add(time.Second), p.Status
	default:
	}
	return Lookup, now, p.Status
}

func matchesTimer(w Wake, p TimerProof) bool {
	return p.TenantID == w.TenantID && p.ID == w.ID && p.Kind == w.Kind && p.Generation == w.Generation
}

func validTimer(w Wake, p TimerProof) bool {
	return matchesTimer(w, p) && p.FireAt.Equal(w.FireAt) && p.PayloadDigest == sha256.Sum256(w.Payload) &&
		validID(p.FireID) && (w.FireID == "" || w.FireID == p.FireID)
}

func (e *Engine) tickTimer(ctx context.Context, w Wake) error {
	switch w.Operation {
	case Lookup:
		return e.lookupTimer(ctx, w)
	case Activate, Settle:
		if w.Kind == "delay" {
			return e.Store.FinishDelay(ctx, w)
		}
		return e.settle(ctx, w)
	default:
		return invalid("未知的计时操作")
	}
}

func (e *Engine) lookupTimer(ctx context.Context, w Wake) error {
	p, err := e.Scheduler.Timer(ctx, w)
	now := e.Clock.Now()
	if err != nil {
		if !errorx.IsCode(err, errorx.CodeNotFound) {
			return err
		}
		if !now.Before(w.FireAt.Add(24 * time.Hour)) {
			return e.Store.ApplyTimer(ctx, w, p, Blocked, TimerProofExpired, time.Time{})
		}
		return e.Store.ApplyTimer(ctx, w, p, Lookup, "TIMER_NOT_FOUND", now.Add(time.Minute))
	}
	if p.Status == Canceled && matchesTimer(w, p) {
		return e.Store.ApplyTimer(ctx, w, p, Blocked, "TIMER_CANCELED", time.Time{})
	}
	if !validTimer(w, p) {
		return e.Store.ApplyTimer(ctx, w, p, Blocked, "TIMER_CONFLICT", time.Time{})
	}
	switch p.Status {
	case "FIRED":
		if !now.Before(w.FireAt) {
			return e.Store.ApplyTimer(ctx, w, p, Settle, "", now)
		}
	case "PENDING", "SCHEDULED", "FIRING", "CLAIMED":
	default:
		return e.Store.ApplyTimer(ctx, w, p, Blocked, "TIMER_"+p.Status, time.Time{})
	}
	return e.Store.ApplyTimer(ctx, w, p, Lookup, "", now.Add(5*time.Second))
}

func (e *Engine) settle(ctx context.Context, w Wake) error {
	if w.FireAt.After(e.Clock.Now()) || !validID(w.FireID) {
		return unknown("唤醒证明尚不完整")
	}
	in := Input{
		Consumer: "rule-wait", ObjectType: w.ObjectType, RuleID: w.RuleID, Wake: &w, Activate: w.Operation == Activate,
		Digest: sha256.Sum256(w.Payload),
		Envelope: ruleengine.Envelope{
			TenantID: w.TenantID, BindingID: w.BindingID, ProductID: w.ProductID, DeviceID: w.DeviceID,
			Source: w.Source, ObjectID: w.ObjectID, MID: w.FireID, RootMID: w.FireID, EventTime: w.FireAt,
			ReceiveTime: w.FireAt,
		},
	}
	_, err := e.Process(ctx, in)
	if pending, ok := errors.AsType[*windowPending](err); ok {
		return errors.Join(pending.cause, e.Coverage.RetryWindow(ctx, w, pending.SourceCheck, pending.delay))
	}
	return err
}
