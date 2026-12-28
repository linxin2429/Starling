package workflow

import (
	"context"
	"crypto/sha256"

	"github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

type prepared struct {
	plain         []byte
	state, cursor sealed
	oldDigest     [32]byte
	actions       []sealed
}

type inputPlan struct {
	id       string
	applied  bool
	frame    sealed
	bindings []wf.Binding
	entries  []prepared
}

type selection struct {
	Reason                            string `json:",omitempty"`
	BindingID, VersionID, ExecutionID string
	Revision                          int64
	Actions                           []string
}

type preparer interface {
	Prepare(ctx context.Context, tenantID string) error
}

// 所有加解密和派发目标预热都在开启提交事务前完成。
func (s *Store) prepare(ctx context.Context, b wf.Batch, dest wf.Destinations) (inputPlan, error) {
	if err := s.verifyCommand(ctx, b.Input); err != nil {
		return inputPlan{}, err
	}
	p := inputPlan{id: s.id(), bindings: make([]wf.Binding, len(b.Items)), entries: make([]prepared, len(b.Items))}

	frames := map[string]ruleengine.Frame{}
	for i := range b.Items {
		d := &b.Items[i]
		m := &p.entries[i]
		p.bindings[i] = d.Binding
		if d.Binding.Retired {
			// 仅允许记录 RETIRED_STATE，仍在事务内核对目录代及范围水位。
			// 此分支不能持有状态、等待、执行或动作，任何可写项仍须锁定活动修订。
			if d.Before.ID != "" || d.After.Changed || d.After.Timer != nil || d.Execution != nil ||
				len(d.After.Actions) > 0 {
				return p, corrupt()
			}
			p.bindings[i].PolicyID = ""
			continue
		}
		if len(d.Frame.Latest) > 0 || len(d.Frame.Params.Values) > 0 {
			frames[d.Binding.BindingID] = d.Frame
		}
		if err := s.prepareDecision(ctx, d, m, dest); err != nil {
			return p, err
		}
	}
	var err error
	raw := sharedRaw(b)
	if len(frames) > 0 || raw != nil {
		data, e := encode(frozenInput{Frames: frames, Raw: raw})
		if e != nil {
			return p, e
		}
		p.frame, err = s.seal(ctx, aad(b.Input.Envelope.TenantID, "rule_input", "frame", p.id), data)
	}
	return p, err
}

func (s *Store) prepareState(ctx context.Context, m *prepared, d *wf.Decision) error {
	if d.Before.Found {
		plain, err := d.Before.Snapshot.MarshalBinary()
		if err != nil {
			return err
		}
		m.oldDigest = sha256.Sum256(plain)
	}
	if !d.After.Changed {
		return nil
	}
	data, err := d.After.Next.MarshalBinary()
	if err != nil {
		return err
	}
	m.plain = data
	m.state, err = s.seal(ctx, aad(d.Binding.TenantID, "rule_state", "snapshot", d.Before.ID), data)
	return err
}

func (s *Store) prepareExecution(ctx context.Context, x *wf.Execution, m *prepared, dest wf.Destinations) error {
	tenant := x.View.TenantID
	if x.Cursor != nil {
		data, err := x.Cursor.MarshalBinary()
		if err != nil {
			return err
		}
		m.cursor, err = s.seal(ctx, aad(tenant, "rule_execution", "cursor", x.View.ID), data)
		if err != nil {
			return err
		}
	}
	m.actions = make([]sealed, len(x.Actions))
	for i := range x.Actions {
		a := &x.Actions[i]
		if err := s.freezeWire(ctx, a, dest); err != nil {
			return err
		}
		frozen := *a
		if frozen.Intent.Kind == ruleengine.Subscription || frozen.Intent.Kind == ruleengine.Sink {
			// 独立目标在同一事务内加密接管载荷，动作核权和结果查证只需原身份。
			frozen.Dispatch.Payload = nil
		}
		data, err := encode(&frozen)
		if err != nil {
			return err
		}
		m.actions[i], err = s.seal(ctx, aad(tenant, "rule_action", "material", a.View.ID), data)
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) freezeWire(ctx context.Context, a *wf.Action, dest wf.Destinations) error {
	if a.PreparationFailure != "" {
		return nil
	}
	switch a.Intent.Kind {
	case ruleengine.Sink, ruleengine.Subscription:
		port := dest.Sink
		if a.Intent.Kind == ruleengine.Subscription {
			port = dest.Subscription
		}
		if port == nil {
			return unavailable("交付目标未装配")
		}
		if warm, ok := port.(preparer); ok {
			return warm.Prepare(ctx, a.Dispatch.TenantID)
		}
	case ruleengine.Notify:
		if err := freezeNotification(a); err != nil {
			a.PreparationFailure = "INVALID_NOTIFICATION"
		}
	default:
		if wf.IsCommand(a.Intent.Kind) {
			if err := freezeCommand(a, s.Targets); err != nil {
				a.PreparationFailure = "COMMAND_NOT_APPROVED"
			}
		}
	}
	return nil
}

func (s *Store) prepareDecision(
	ctx context.Context, d *wf.Decision, m *prepared, dest wf.Destinations,
) error {
	if d.Before.ID != "" {
		if err := s.prepareState(ctx, m, d); err != nil {
			return err
		}
	}
	if x := d.Execution; x != nil {
		if err := s.prepareExecution(ctx, x, m, dest); err != nil {
			return err
		}
	}
	return nil
}

type frozenInput struct {
	Frames map[string]ruleengine.Frame
	Raw    []byte
}

func sharedRaw(b wf.Batch) []byte {
	if b.Input.Envelope.Source == ruleengine.Raw {
		for i := range b.Items {
			d := &b.Items[i]
			if d.Execution == nil || d.Execution.Cursor == nil {
				continue
			}
			for _, n := range d.Binding.Definition.Nodes {
				if n.Action != nil && n.Action.Kind == ruleengine.Subscription {
					return b.Input.Raw
				}
			}
		}
	}
	return nil
}
