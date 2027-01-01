package workflow

import (
	"context"
	"errors"
	"time"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/ruleengine"
)

// Remote 在业务事务之外交付固定意图或查证原业务键。查证绝不产生第二个真实动作。
type Remote interface {
	Issue(ctx context.Context, a Action) (Result, error)
	Lookup(ctx context.Context, a Action) (Result, error)
	RecheckOffline(ctx context.Context, s OfflineSpan) (bool, error)
}

// OfflineSpan 标识一次离线。同一会话代内 OFFLINE 是最终状态，会话代相同就是同一次。
type OfflineSpan struct {
	TenantID, ProductID, DeviceID string
	Epoch                         int64
}

// Deliver 处理已经持有租约的工作项。丢失应答和失租恢复都先按原业务键核实。
func (e *Engine) Deliver(ctx context.Context, a Action) error {
	x, ready, err := e.loadAction(ctx, a)
	if err != nil || !ready {
		return err
	}
	observation, err := e.dispatch(ctx, a, x.View)
	if err != nil {
		return e.dispatchError(ctx, a, x, err)
	}
	e.Metrics.Attempt(ctx, a.View.Kind, observation.Status)
	if observation.Status == "" || knownResult(a, observation) {
		return e.await(ctx, a, x)
	}
	return e.advance(ctx, a, x, observation)
}

func (e *Engine) loadAction(ctx context.Context, a Action) (Execution, bool, error) {
	x, received, err := e.Store.Progress(ctx, a)
	if err != nil {
		return x, false, e.deferError(ctx, a, err)
	}
	if a.PreparationFailure != "" {
		return x, false, e.advance(ctx, a, x, preflightResult(a.PreparationFailure))
	}
	if received != nil {
		return x, false, e.advance(ctx, a, x, *received)
	}
	if localExpiry(a, e.Clock.Now()) {
		return x, false, e.advance(ctx, a, x, Result{Status: Expired, Reason: "ACTION_EXPIRED"})
	}
	return x, true, nil
}

func localExpiry(a Action, now time.Time) bool {
	if a.Armed && a.Intent.Kind != ruleengine.Script || a.View.Status != Ready || now.Before(a.Dispatch.Deadline) {
		return false
	}
	switch a.Intent.Kind {
	case ruleengine.Notify, ruleengine.Sink, ruleengine.Subscription, ruleengine.CallScene:
		return false
	default:
		return true
	}
}

func knownResult(a Action, r Result) bool {
	if r.Revision > 0 {
		return r.Revision <= a.View.DownstreamRevision
	}
	// 缓存中的告警信号可能尚无实例修订，相同状态不得反复记为新回执。
	return r.Status == a.View.Status && (r.Status == Accepted || r.Status == Waiting || r.Status == Unknown)
}

func (e *Engine) dispatchError(ctx context.Context, a Action, x Execution, err error) error {
	e.Metrics.Attempt(ctx, a.View.Kind, "error")
	if (!a.Armed || a.Intent.Kind == ruleengine.Script) && errorx.IsReason(err, errorx.ReasonPermissionDenied) {
		return e.advance(ctx, a, x, Result{Status: Canceled, Reason: "GRANT_REVOKED"})
	}
	if !e.Clock.Now().Before(receiptDeadline(a)) && commandPending(a.View.Status) {
		return e.await(ctx, a, x)
	}
	return e.deferError(ctx, a, err)
}

// deferError 保留可重试事实，工作进程事件边界统一记一次错误。
func (e *Engine) deferError(ctx context.Context, a Action, cause error) error {
	next := nextCheck(a, e.Clock.Now())
	return errors.Join(cause, e.Store.DeferAction(ctx, a, next, errorx.ReasonOf(cause)))
}

func nextCheck(a Action, now time.Time) time.Time {
	delay := time.Second << min(max(a.View.Attempts-1, 0), 6)
	if a.View.Status == Unknown && !a.ReconcileUntil.IsZero() {
		for _, d := range []time.Duration{48 * time.Hour, 24 * time.Hour, time.Hour, 0} {
			if at := a.ReconcileUntil.Add(-d); at.After(now) {
				return at
			}
		}
	}
	at := now.Add(delay)
	if limit := receiptDeadline(a); now.Before(limit) {
		at = earlier(at, limit)
	}
	return at
}

func receiptDeadline(a Action) time.Time {
	if a.Intent.Kind != ruleengine.Notify || a.View.Deadline.IsZero() {
		return a.Dispatch.Deadline
	}
	if !a.ReconcileUntil.IsZero() {
		// 物理发送只有 24 h 等待证明，之后仍保留补记查证直至 72 h。
		return earlier(a.View.Deadline, a.ReconcileUntil.Add(-48*time.Hour))
	}
	return a.View.Deadline
}

func (e *Engine) await(ctx context.Context, a Action, x Execution) error {
	now := e.Clock.Now()
	if !now.Before(receiptDeadline(a)) && commandPending(a.View.Status) {
		return e.advance(ctx, a, x, Result{Status: Unknown, Reason: "UNCONFIRMED", ReconcileUntil: a.ReconcileUntil})
	}
	return e.Store.DeferAction(ctx, a, nextCheck(a, now), "")
}

func (e *Engine) dispatch(ctx context.Context, a Action, x ExecutionView) (Result, error) {
	switch a.Intent.Kind {
	case ruleengine.Sink, ruleengine.Subscription:
		return e.destination(ctx, a)
	case ruleengine.Delay:
		// 到期结果只来自受信的规则等待，不能按本地墙钟恢复后继。
		return Result{}, nil
	case ruleengine.CallScene:
		return e.call(ctx, a, x)
	case ruleengine.EnableScene, ruleengine.DisableScene:
		if _, err := e.authorize(ctx, a, false); err != nil {
			return Result{}, err
		}
		return e.Catalog.Toggle(ctx, a.Dispatch, a.Intent.Kind == ruleengine.EnableScene)
	case ruleengine.Notify:
		if a.RetryID == "" {
			return e.Remote.Lookup(ctx, a)
		}
	default:
		if a.Intent.Kind != ruleengine.Script && (a.Armed || a.View.DownstreamRevision > 0) {
			return e.recoverIssue(ctx, a, x)
		}
	}
	return e.issue(ctx, a, x)
}

func (e *Engine) recoverIssue(ctx context.Context, a Action, x ExecutionView) (Result, error) {
	r, err := e.Remote.Lookup(ctx, a)
	if !errorx.IsCode(err, errorx.CodeNotFound) || a.View.DownstreamRevision > 0 {
		return r, err
	}
	// 仅当具备持久业务键的接收方明确尚未接管，才允许原请求在有效期内重投。
	if !IsCommand(a.Intent.Kind) && a.Intent.Kind != ruleengine.Signal && a.Intent.Kind != ruleengine.ManagedSignal {
		return Result{}, err
	}
	if !e.Clock.Now().Before(a.Dispatch.Deadline) {
		return Result{}, nil
	}
	return e.issue(ctx, a, x)
}

func (e *Engine) issue(ctx context.Context, a Action, x ExecutionView) (Result, error) {
	if !a.CommandWindowOpen(e.Clock.Now()) {
		return Result{Status: Expired, Reason: "ACTION_EXPIRED"}, nil
	}
	ctx, cancel := context.WithTimeout(ctx, a.Dispatch.Deadline.Sub(e.Clock.Now()))
	defer cancel()
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	if a.Evidence.Kind == "OFFLINE_DURATION" && a.Intent.Signal == "RAISE" {
		ok, err := e.Remote.RecheckOffline(ctx, OfflineSpan{
			TenantID: a.Dispatch.TenantID, ProductID: a.Dispatch.ProductID, DeviceID: a.Dispatch.DeviceID,
			Epoch: a.Evidence.Epoch,
		})
		if err != nil {
			return Result{}, err
		}
		if !ok {
			return Result{Status: Skipped, Reason: "CONNECTIVITY_CHANGED"}, nil
		}
	}
	until, err := e.authorize(ctx, a, false)
	if errorx.IsCode(err, errorx.CodePermissionDenied) {
		return Result{Status: Canceled, Reason: "GRANT_REVOKED"}, nil
	}
	if err != nil {
		return Result{}, err
	}
	if a.Intent.Kind == ruleengine.ManagedSignal && len(a.Wire) == 0 {
		b, loadErr := e.signalBinding(ctx, x, a)
		if loadErr != nil {
			return Result{}, loadErr
		}
		a, err = e.Store.NumberSignal(ctx, a, b, e.Catalog)
		if errorx.IsReason(err, "RULE_STALE_SIGNAL") {
			return Result{Status: Skipped, Reason: "EVIDENCE_EXPIRED"}, nil
		}
		if err != nil {
			return Result{}, err
		}
	}
	if err := e.arm(ctx, a, until); err != nil {
		return Result{}, err
	}
	return e.Remote.Issue(ctx, a)
}

func (e *Engine) arm(ctx context.Context, a Action, until time.Time) error {
	if err := e.Store.Arm(ctx, a); err != nil {
		return err
	}
	if !e.Clock.Now().Before(until) {
		return unknown("派发许可已过期")
	}
	if !a.Armed {
		e.Metrics.FirstDispatch(ctx, a.View.Kind, "ok", e.Clock.Since(a.View.CreatedAt))
	}
	return nil
}

// 待复核动作未编号前可跨兼容策略修订。仅封存事务转移过的游标可以选择当前版本。
func (e *Engine) signalBinding(ctx context.Context, x ExecutionView, a Action) (Binding, error) {
	d := a.Dispatch
	if a.ReviewRevision == 0 || d.TargetRevision == a.ReviewRevision {
		return e.restore(ctx, x, a)
	}
	if a.ReviewRevision < d.TargetRevision {
		return Binding{}, forbidden()
	}
	bs, err := e.Catalog.Select(ctx, Selection{
		TenantID: d.TenantID, RuleID: d.RuleID, BindingID: d.BindingID, ObjectType: d.ObjectType, ObjectID: d.ObjectID,
		ProductID: d.ProductID, DeviceID: d.DeviceID, Kind: ruleengine.Source(x.SourceKind), At: e.Clock.Now(),
		SecuritySource: d.SecuritySource, SecurityScope: d.SecurityScope,
	})
	if err != nil {
		return Binding{}, err
	}
	if len(bs) != 1 {
		return Binding{}, forbidden()
	}
	b := bs[0]
	if b.PolicyID != d.DestinationID || b.PolicyRevision != a.ReviewRevision ||
		b.TenantID != d.TenantID || b.BindingID != d.BindingID || b.MembershipSegmentID != d.MembershipSegmentID ||
		b.StateEpoch != a.Evidence.StateEpoch {
		return Binding{}, forbidden()
	}
	return b, nil
}

func (e *Engine) destination(ctx context.Context, a Action) (Result, error) {
	d := e.destinations.Sink
	if a.Intent.Kind == ruleengine.Subscription {
		d = e.destinations.Subscription
	}
	if d == nil {
		return Result{}, unknown("转发目标未启用")
	}
	if a.RetryID != "" {
		if _, err := e.authorize(ctx, a, false); err != nil {
			return Result{}, err
		}
		if err := d.Retry(ctx, a.Dispatch.TenantID, a.View.ID, a.RetryID); err != nil {
			return Result{}, err
		}
	}
	return d.Result(ctx, a.Dispatch.TenantID, a.View.ID)
}

func (e *Engine) call(ctx context.Context, a Action, x ExecutionView) (Result, error) {
	d := a.Dispatch
	if !validID(a.Intent.BindingID) || !validID(a.Intent.VersionID) || d.Hop > 8 || len(d.Ancestors) >= 3 {
		return Result{}, invalid("调用目标缺少固定绑定或版本")
	}
	fields := make(map[string]ruleengine.Reading, len(a.Intent.Inputs))
	for k, v := range a.Intent.Inputs {
		fields[k] = ruleengine.Reading{Value: v, Complete: true}
	}
	in := Input{
		Consumer: "rule-child", RuleID: d.DestinationID, VersionID: a.Intent.VersionID,
		Revision: a.Intent.Revision, Parent: &d, ObjectType: x.ObjectType, Envelope: ruleengine.Envelope{
			TenantID: d.TenantID, BindingID: a.Intent.BindingID, ProductID: d.ProductID, DeviceID: d.DeviceID,
			ObjectID: x.ObjectID, MID: d.ActionID, RootMID: d.RootMID, CausationMID: d.InputMID, Hop: int(d.Hop),
			Source: ruleengine.Child, Fields: fields, EventTime: d.EventTime, ReceiveTime: a.View.CreatedAt,
		},
	}
	hash, err := digest(in.Envelope)
	if err != nil {
		return Result{}, err
	}
	in.Digest = hash
	out, found, err := e.Store.Committed(ctx, in)
	if err == nil && !found {
		if !e.Clock.Now().Before(d.Deadline) {
			return Result{Status: Expired, Reason: "ACTION_EXPIRED"}, nil
		}
		if _, err = e.authorize(ctx, a, false); err != nil {
			return Result{}, err
		}
		out, err = e.Process(ctx, in)
	}
	if err != nil {
		return Result{}, err
	}
	if len(out.Executions) != 1 {
		return Result{}, unknown("子场景尚未接管")
	}
	child := out.Executions[0]
	result := Result{
		Revision: child.Revision, DownstreamID: child.ID, Status: child.Status,
		AcceptedAt: child.CreatedAt, CompletedAt: child.CompletedAt,
	}
	if result.Status == Waiting {
		result.Status = Accepted
	}
	return result, nil
}

func (e *Engine) advance(ctx context.Context, a Action, x Execution, r Result) error {
	now := e.Clock.Now().UTC()
	tr := Transition{Original: a, Observation: r, Execution: x, At: now}
	if err := e.resume(ctx, &tr); err != nil {
		return e.deferError(ctx, a, err)
	}
	if err := e.Store.Apply(ctx, tr, e.destinations); err != nil {
		return e.deferError(ctx, a, err)
	}
	e.Metrics.Action(ctx, a.View.Kind, tr.Observation.Status)
	return nil
}

func (e *Engine) resume(ctx context.Context, tr *Transition) error {
	a, x, r := tr.Original, &tr.Execution, tr.Observation
	status, pass := gate(a, r)
	if !pass || !a.View.GateSatisfiedAt.IsZero() {
		return nil
	}
	if x.Cursor == nil {
		tr.Advance = true
		return nil
	}
	if r.Reason == "GRANT_REVOKED" || r.Reason == "ROLLOUT_DISABLED" {
		return tr.stop(r.Reason)
	}
	b, err := e.restore(ctx, x.View, a)
	if errorx.IsCode(err, errorx.CodePermissionDenied) {
		return tr.stop("GRANT_REVOKED")
	}
	if err != nil {
		return err
	}
	result := ruleengine.Receipt{
		Path: a.Intent.Path, Revision: a.View.Revision + 1, Status: status,
		Time: tr.At, Outputs: r.Outputs,
	}
	next, err := b.Plan.Resume(ctx, *x.Cursor, result)
	if err != nil {
		return err
	}
	tr.Advance = true
	tr.recordOutcome(next)
	x.Cursor = next.Cursor
	x.View.Trace = append(x.View.Trace, next.Trace...)
	if len(next.Actions) == 0 {
		return nil
	}
	return e.continueActions(ctx, tr, b, next)
}

// stop 核销已知结果并封闭未决游标，不再沿任何成功或失败出口产生新动作。
func (tr *Transition) stop(reason string) error {
	tr.Advance, tr.Blocked, tr.BlockReason = true, true, reason
	tr.Execution.Cursor = nil
	return nil
}

func (tr *Transition) recordOutcome(next ruleengine.Decision) {
	tr.Outcome = next.Outcome
	if tr.Original.Intent.Kind != ruleengine.Script {
		return
	}
	for _, trace := range next.Trace {
		if trace.NodeID == tr.Original.Intent.NodeID && trace.Path == tr.Original.Intent.Path &&
			trace.Reason == Succeeded {
			tr.ValidatedTransform = true
		}
	}
	for _, note := range next.Diagnostics {
		if note.Reason == "INVALID_SCRIPT_OUTPUT" {
			tr.Observation.Status, tr.Observation.Reason, tr.Observation.Outputs = Failed, note.Reason, nil
			tr.Outcome = Failed
			tr.ValidatedTransform = false
			return
		}
	}
}

func (e *Engine) continueActions(ctx context.Context, tr *Transition, b Binding, next ruleengine.Decision) error {
	a, x := tr.Original, &tr.Execution
	if !e.enabled(x.View.TenantID) {
		return tr.stop("ROLLOUT_DISABLED")
	}
	if !tr.At.Before(x.View.Deadline) {
		return tr.stop("EXECUTION_EXPIRED")
	}
	outputs := make([]Action, 0, len(next.Actions))
	env := ruleengine.Envelope{
		TenantID: b.TenantID, DeviceID: a.Dispatch.DeviceID, ProductID: a.Dispatch.ProductID,
		ObjectID: x.View.ObjectID, EventTime: a.Dispatch.EventTime, ReceiveTime: tr.At, Topic: a.Dispatch.TopicClass,
	}
	in := Input{
		Envelope: env, Raw: x.Raw,
		SecurityScope: a.Dispatch.SecurityScope, SecuritySource: a.Dispatch.SecuritySource,
	}
	for idx := range next.Actions {
		it := next.Actions[idx]
		out, err := e.buildAction(in, env, &Decision{Binding: b, After: next}, x.View, it, tr.At)
		if err != nil {
			return err
		}
		out.Dispatch.Ancestors = a.Dispatch.Ancestors
		out.Dispatch.SelectedAt = a.Dispatch.SelectedAt
		out.Dispatch.ActorID, out.Dispatch.Initiator = a.Dispatch.ActorID, a.Dispatch.Initiator
		out.Dispatch.AppRevision, out.Dispatch.AccessKeyRef = a.Dispatch.AppRevision, a.Dispatch.AccessKeyRef
		if out.PreparationFailure == "" {
			if _, err = e.authorize(ctx, out, false); err != nil {
				if errorx.IsCode(err, errorx.CodePermissionDenied) {
					return tr.stop("GRANT_REVOKED")
				}
				return err
			}
		}
		outputs = append(outputs, out)
	}
	x.Actions = append(x.Actions, outputs...)
	return nil
}

func (e *Engine) restore(ctx context.Context, x ExecutionView, a Action) (Binding, error) {
	wanted := Selection{
		Restore:  true,
		TenantID: x.TenantID, RuleID: x.RuleID, BindingID: x.BindingID, VersionID: x.VersionID,
		DeviceID: a.Dispatch.DeviceID, ProductID: a.Dispatch.ProductID, ObjectID: x.ObjectID, ObjectType: x.ObjectType,
		Kind: ruleengine.Source(x.SourceKind), Revision: x.BindingRevision, At: a.Dispatch.SelectedAt,
		SecuritySource: a.Dispatch.SecuritySource, SecurityScope: a.Dispatch.SecurityScope,
	}
	if wanted.At.IsZero() {
		wanted.At = x.CreatedAt
	}
	bindings, err := e.Catalog.Select(ctx, wanted)
	if err != nil {
		return Binding{}, err
	}
	if len(bindings) != 1 {
		return Binding{}, unknown("原执行绑定不可用")
	}
	b := bindings[0]
	if b.Plan == nil || b.BindingRevision != x.BindingRevision || b.VersionID != x.VersionID ||
		b.BindingID != x.BindingID ||
		b.TenantID != x.TenantID || b.RuleID != x.RuleID {
		return Binding{}, invalid("恢复游标与固定版本不一致")
	}
	// 当前授权只能收窄，恢复不能使用新版本扩充原意图权限或替换成员段。
	b.Grant, b.Members, b.MembershipSegmentID = a.Dispatch.Grant, a.Dispatch.Members, a.Dispatch.MembershipSegmentID
	return b, nil
}

func gate(a Action, r Result) (string, bool) {
	switch r.Status {
	case Succeeded:
		return Succeeded, true
	case Accepted:
		return Accepted, a.Intent.Completion == Accepted
	case Failed, Expired, Canceled, Skipped:
		return Failed, true
	case Unknown, Partial:
		return Unknown, true
	default:
		return "", false
	}
}
