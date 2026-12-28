package workflow

import (
	"context"
	"time"

	"github.com/linxin2429/Starling/pkg/ruleengine"
)

func (e *Engine) enabled(tenant string) bool {
	return e.Internal != nil && e.Internal(tenant)
}

func (e *Engine) permitted(tenant string, kind ruleengine.ActionKind) bool {
	if !e.enabled(tenant) {
		return false
	}
	if !IsCommand(kind) && kind != ruleengine.Sink {
		return true
	}
	return e.External != nil && e.External(tenant)
}

// disabled 不新建执行。原有命令回证、等待、计划与告警前缀仍须落库，避免回退破坏已承担的义务。
func (e *Engine) disabled(ctx context.Context, in Input) (CommitResult, error) {
	switch {
	case in.Trigger != nil || in.Parent != nil:
		out, found, err := e.Store.Committed(ctx, in)
		if err != nil || found {
			return out, err
		}
		return CommitResult{}, forbidden()
	case in.Command != nil || in.Wake != nil || in.Occurrence != nil || in.AlarmSeq != 0:
		return e.Store.Commit(ctx, Batch{Input: in, At: e.Clock.Now().UTC()}, e.Catalog, e.destinations)
	default:
		e.Metrics.EngineDecision(ctx, string(in.Envelope.Source), "disabled")
		return CommitResult{}, nil
	}
}

func (e *Engine) observeLatency(ctx context.Context, ev ruleengine.Envelope) {
	if ev.Source != ruleengine.Property {
		return
	}
	for idx := range ev.Fields {
		point := ev.Fields[idx]
		if point.Eligible && !point.SampleTime.IsZero() {
			e.Metrics.Late(ctx, "sample", max(0, ev.ReceiveTime.Sub(point.SampleTime)))
		}
	}
}

func (e *Engine) admitAction(a *Action, d *Decision, at time.Time) {
	if !e.permitted(a.Dispatch.TenantID, a.Intent.Kind) {
		a.PreparationFailure = "ROLLOUT_DISABLED"
		return
	}
	if !a.CommandWindowOpen(at) {
		a.PreparationFailure = "ACTION_EXPIRED"
		return
	}
	if a.Intent.Kind != ruleengine.Notify {
		return
	}
	for i := range d.Binding.Definition.Nodes {
		n := &d.Binding.Definition.Nodes[i]
		if n.ID == a.Intent.NodeID && n.Action != nil {
			// SEND 只约束新增外发，业务等待仍受原分支时限约束。
			a.Dispatch.Deadline = n.Action.NotificationDeadline(at, a.Dispatch.Deadline)
			break
		}
	}
	if a.Dispatch.Deadline.Before(at.Add(time.Minute)) {
		a.PreparationFailure = "ACTION_EXPIRED"
	}
}

func preflightResult(reason string) Result {
	status := Failed
	switch reason {
	case "ROLLOUT_DISABLED":
		status = Canceled
	case "EVIDENCE_EXPIRED":
		status = Skipped
	case "ACTION_EXPIRED":
		status = Expired
	}
	return Result{Status: status, Reason: reason}
}
