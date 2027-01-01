package workflow

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"maps"
	"slices"
	"time"
	"uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/ruleengine"
)

// Process 承担一个输入的完整提交。权限或范围缺证时，返回错误使输入仍可重投。
func (e *Engine) Process(ctx context.Context, in Input) (CommitResult, error) {
	start := e.Clock.Now()
	if err := validateInput(in); err != nil {
		return CommitResult{}, err
	}
	source := string(in.Envelope.Source)
	if in.Envelope.Simulated {
		e.Metrics.EngineDecision(ctx, source, "simulated")
		return CommitResult{}, nil
	}
	if !e.enabled(in.Envelope.TenantID) {
		return e.disabled(ctx, in)
	}
	e.observeLatency(ctx, in.Envelope)
	for range 3 {
		out, err := e.process(ctx, in)
		if errorx.IsReason(err, errorx.ReasonConflict) {
			e.Metrics.State(ctx, "commit", "conflict")
			continue
		}
		if err != nil {
			return CommitResult{}, err
		}
		if !out.Duplicate {
			e.Metrics.Decision(ctx, source, "ok", e.Clock.Since(start))
		}
		return out, nil
	}
	return CommitResult{}, Conflict()
}

func validateInput(in Input) error {
	ev := in.Envelope
	if !validID(ev.TenantID) || !validID(ev.MID) || in.Consumer == "" || ev.Source == "" ||
		ev.ReceiveTime.IsZero() || ev.EventTime.IsZero() || ev.Hop < 0 || ev.Hop > 8 {
		return invalid("规则输入缺少可信租户、来源或时刻")
	}
	if ev.Hop > 0 && (!validID(ev.RootMID) || !validID(ev.CausationMID)) {
		return invalid("联动缺少可信因果链")
	}
	if !validID(cmp.Or(ev.ObjectID, ev.DeviceID, ev.BindingID)) {
		return invalid("规则输入缺少业务对象")
	}
	if ev.Source == ruleengine.Command && in.Command == nil {
		return invalid("指令终态缺少原始证据")
	}
	return nil
}

func validID(s string) bool {
	id, err := uuid.Parse(s)
	return err == nil && id != uuid.Nil() && id.String() == s
}

func (e *Engine) process(ctx context.Context, in Input) (CommitResult, error) {
	if in.Redelivered && len(in.ExtraSamples) == 0 {
		out, found, err := e.Store.Committed(ctx, in)
		if err != nil || found {
			return out, err
		}
	}
	q, trigger, err := selection(in, e.Clock.Now())
	if err != nil {
		return CommitResult{}, err
	}
	trigger = trigger && in.Envelope.Hop < 8
	bindings, err := e.selectBindings(ctx, q, trigger)
	if err == nil {
		e.Metrics.Candidates(ctx, string(q.Kind), len(bindings))
		if len(bindings) > 64 {
			err = budgetExceeded()
		}
	}
	if q.HistoryOnly {
		return e.commitHistory(ctx, in, bindings, err)
	}
	if err != nil {
		return CommitResult{}, err
	}
	required := evidenceRequired(in)
	if required || readsMutable(bindings) {
		already, found, queryErr := e.Store.Committed(ctx, in)
		if queryErr != nil || found {
			return already, queryErr
		}
	}
	return e.commitInput(ctx, in, bindings, trigger, required)
}

func (e *Engine) commitInput(
	ctx context.Context, in Input, bindings []Binding, trigger, required bool,
) (CommitResult, error) {
	b, err := e.evaluate(ctx, in, bindings)
	if err != nil {
		return CommitResult{}, err
	}
	b.TriggerCommand = trigger && in.Command != nil
	if !required && len(b.Items) == 0 {
		e.Metrics.EngineDecision(ctx, string(in.Envelope.Source), "filtered")
		return CommitResult{}, nil
	}
	if (in.Trigger != nil || in.Parent != nil) && len(b.Items) != 1 {
		return CommitResult{}, forbidden()
	}
	out, err := e.Store.Commit(ctx, b, e.Catalog, e.destinations)
	if err == nil && !out.Duplicate {
		e.countResumed(ctx, b.Items)
	}
	return out, err
}

func (e *Engine) selectBindings(ctx context.Context, q Selection, trigger bool) ([]Binding, error) {
	if !trigger {
		return nil, nil
	}
	return e.Catalog.Select(ctx, q)
}

func evidenceRequired(in Input) bool {
	return in.Command != nil || in.Wake != nil || in.Trigger != nil || in.Parent != nil || in.AlarmSeq > 0 ||
		in.Envelope.Source == ruleengine.Security || in.Occurrence != nil
}

func readsMutable(bindings []Binding) bool {
	for i := range bindings {
		d := &bindings[i].Definition
		if slices.ContainsFunc(d.Reads, func(r ruleengine.Read) bool { return r.Kind == ruleengine.Latest }) ||
			slices.ContainsFunc(d.Nodes, func(n ruleengine.Node) bool { return n.Window != nil }) {
			return true
		}
	}
	return false
}

func selection(in Input, now time.Time) (Selection, bool, error) {
	ev := in.Envelope
	q := Selection{
		Observe:       in.Wake == nil && !in.Activate && in.Trigger == nil && in.Parent == nil,
		SecurityScope: in.SecurityScope, SecuritySource: in.SecuritySource,
		TenantID: ev.TenantID, RuleID: in.RuleID, BindingID: ev.BindingID, VersionID: in.VersionID,
		ProductID: ev.ProductID, DeviceID: ev.DeviceID, ObjectType: in.ObjectType,
		ObjectID: cmp.Or(ev.ObjectID, ev.DeviceID, ev.BindingID), At: ev.ReceiveTime,
		Kind: ev.Source, Revision: in.Revision,
	}
	if in.Suppressed {
		return q, false, nil
	}
	if in.Wake != nil {
		// 状态等待按实际结算时刻选出口，延迟动作不进入此路径。
		q.At = now
		return q, true, nil
	}
	switch ev.Source {
	case ruleengine.Command:
		q.At = in.Command.FinishedAt
		q.Keys = []string{ev.Method}
		ok, err := commandTrigger(in)
		return q, ok, err
	case ruleengine.Raw, ruleengine.Event, ruleengine.Status, ruleengine.Alarm, ruleengine.Security:
		q.Keys = []string{cmp.Or(ev.EventID, ev.Topic, ev.PolicyID, ev.SecurityKind, ev.State)}
	case ruleengine.Property:
		q.HistoryOnly = len(in.ExtraSamples) > 0
		model, err := readingModel(ev.Fields)
		if err != nil || model == 0 {
			return q, false, err
		}
		q.ModelVersion = model
		q.Keys = slices.Sorted(maps.Keys(ev.Fields))
	default:
	}
	return q, true, nil
}

func readingModel(fields map[string]ruleengine.Reading) (int64, error) {
	var version int64
	for key := range fields {
		p := fields[key]
		if p.ModelVersion < 0 || p.Eligible && p.ModelVersion == 0 {
			return 0, invalid("属性事件缺少可信模型修订")
		}
		if version > 0 && p.ModelVersion != 0 && p.ModelVersion != version {
			return 0, invalid("属性事件混入不同模型修订")
		}
		if p.ModelVersion > 0 {
			version = p.ModelVersion
		}
	}
	return version, nil
}

// commandTrigger 只在原始终态且有确定写出判定时产生独立输入。补记与回执投影互不抢占。
func commandTrigger(in Input) (bool, error) {
	c, ev := in.Command, in.Envelope
	if !validID(c.ID) || ev.Revision < 1 || ev.TerminalRevision < 0 || ev.Revision < ev.TerminalRevision ||
		(c.Creator == "system:rule") != (c.ActionID != "") ||
		(c.ActionID != "" && (!validID(c.ActionID) || ev.Hop < 1)) {
		return false, invalid("指令终态身份或修订矛盾")
	}
	if ev.TerminalRevision == 0 || ev.Revision != ev.TerminalRevision || !commandTerminal(ev.State) {
		return false, nil
	}
	return verifiedTerminal(c, ev), nil
}

func verifiedTerminal(c *CommandFact, ev ruleengine.Envelope) bool {
	if c.Attempts < 0 || c.FinishedAt.IsZero() || c.CreatedAt.IsZero() || c.FinishedAt.Before(c.CreatedAt) ||
		ev.DeliveryUnconfirmed == nil || *ev.DeliveryUnconfirmed {
		return false
	}
	if !ordered(c.SentAt, c.CreatedAt) || !ordered(c.DeliveredAt, c.CreatedAt) {
		return false
	}
	if c.ErrorReason == "COMMAND_DELIVERY_UNKNOWN" {
		return false
	}
	if c.Answered || !c.SentAt.IsZero() || !c.DeliveredAt.IsZero() {
		return true
	}
	return c.confirmedNotSent(ev.State)
}

func ordered(at, from time.Time) bool { return at.IsZero() || !at.Before(from) }

func commandTerminal(state string) bool {
	switch state {
	case Succeeded, Failed, "TIMEOUT", Expired, Canceled:
		return true
	default:
		return false
	}
}

func budgetExceeded() error {
	return errorx.ResourceExhausted(errorx.ReasonQuotaExceeded, "单次规则决定超出预算").WithCause(ruleengine.ErrBudget)
}

func (e *Engine) evaluate(ctx context.Context, in Input, bindings []Binding) (Batch, error) {
	start := e.Clock.Now()
	slices.SortFunc(bindings, func(a, b Binding) int { return cmp.Compare(a.BindingID, b.BindingID) })
	batch := Batch{Input: in, At: start.UTC(), Items: make([]Decision, 0, len(bindings))}
	latest, err := e.readLatest(ctx, in, bindings)
	if err != nil {
		return Batch{}, err
	}
	actions, total := 0, len(in.Raw)
	for i := range bindings {
		if i > 0 && bindings[i-1].BindingID == bindings[i].BindingID {
			return Batch{}, invalid("重复的候选绑定")
		}
		d, ok, err := e.decide(ctx, in, bindings[i], latest, start)
		if err != nil {
			return Batch{}, err
		}
		if !ok {
			continue
		}
		actions += len(d.After.Actions)
		totalBytes, err := decisionSize(&d)
		if err != nil {
			return Batch{}, err
		}
		total += totalBytes
		if actions > 128 || total > 8<<20 {
			return Batch{}, budgetExceeded()
		}
		batch.Items = append(batch.Items, d)
	}
	e.Metrics.Engine(ctx, "evaluate", e.Clock.Since(start))
	return batch, nil
}

func decisionSize(d *Decision) (int, error) {
	frame, err := json.Marshal(d.Frame)
	if err != nil {
		return 0, err
	}
	if len(frame) > 32<<10 {
		return 0, budgetExceeded()
	}
	state, err := json.Marshal(d.After.Next)
	if err != nil {
		return 0, err
	}
	if len(state) > 64<<10 {
		return 0, budgetExceeded()
	}
	total := len(frame) + len(state)
	if d.Execution != nil {
		for i := range d.Execution.Actions {
			a := &d.Execution.Actions[i]
			// RAW 在决定中只冻结一个来源引用，每个实际接管该载荷的目标仍计入交付内容。
			size := len(a.Dispatch.Payload)
			if size == 0 && len(a.Intent.Inputs) > 0 {
				data, e := MarshalValues(a.Intent.Inputs)
				if e != nil {
					return 0, e
				}
				size = len(data)
			}
			total += size
		}
	}
	return total, nil
}

func digest(v any) ([32]byte, error) {
	b, err := json.Marshal(v, json.Deterministic(true))
	return sha256.Sum256(b), err
}

// confirmedNotSent 仅用于没有发送、投递和设备应答证据的终态。
// 接入层在写出前明确拒绝也会消耗尝试次数，不能把尝试数直接当作交付证据。
func (c CommandFact) confirmedNotSent(state string) bool {
	if state != Canceled && state != Expired && state != Failed {
		return false
	}
	if c.Attempts == 0 {
		return state != Failed || c.ErrorReason != ""
	}
	switch c.ErrorReason {
	case "COMMAND_DELIVERY_REJECTED", "COMMAND_SCRIPT_FAILED", "COMMAND_QUEUE_FULL", "COMMAND_SUPERSEDED",
		"COMMAND_RULE_AUTHORIZATION_REVOKED", "COMMAND_RULE_TARGET_UNSAFE", "DEVICE_NOT_SUBSCRIBED":
		return true
	default:
		return false
	}
}

// CommandOutcome 统一查询、发起应答和 COMMAND 事件的业务判定。确认终态与确认设备效果分别处理。
func CommandOutcome(c CommandFact, ev ruleengine.Envelope) string {
	if !commandTerminal(ev.State) {
		return Accepted
	}
	if ev.TerminalRevision <= 0 || !verifiedTerminal(&c, ev) || ev.State == "TIMEOUT" {
		return Unknown
	}
	if ev.State == Succeeded {
		return Succeeded
	}
	if !c.Answered && (!c.SentAt.IsZero() || !c.DeliveredAt.IsZero()) {
		return Unknown
	}
	return Failed
}
