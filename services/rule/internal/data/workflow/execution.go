package workflow

import (
	"context"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func (s *Store) startExecution(
	ctx context.Context, tx *gorm.DB, inputID string, d *wf.Decision, m *prepared, dest wf.Destinations,
) error {
	x := d.Execution
	v := x.View
	trace, err := encode(v.Trace)
	if err != nil {
		return err
	}
	var state, revision any
	if d.After.Changed {
		state, revision = d.Before.ID, d.After.Next.Revision
	}
	if x.Cursor == nil {
		m.cursor = sealed{}
	}
	err = one(tx.Exec(`INSERT INTO rule_execution(id,tenant_id,input_id,input_mid,root_mid,causation_mid,hop,
        rule_id,binding_id,binding_revision,version_id,release_id,scope_revision,grant_id,object_type,object_id,
        state_id,state_revision,source_kind,status,reason,revision,deadline_at,completed_at,action_count,
        failed_count,restricted,trace,cursor_cipher,key_version,created_at,updated_at)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		v.ID, v.TenantID, inputID, v.InputMID, v.RootMID, nullID(v.CausationMID), v.Hop,
		v.RuleID, v.BindingID, v.BindingRevision, v.VersionID, nullID(v.ReleaseID), d.Binding.ScopeRevision,
		nullID(d.Binding.Grant.ID), v.ObjectType, v.ObjectID, state, revision, v.SourceKind, v.Status, v.Reason,
		v.Revision, v.Deadline, nullTime(v.CompletedAt), v.ActionCount, v.FailedCount, v.Restricted, trace,
		m.cursor.cipher,
		m.cursor.key(), v.CreatedAt, v.UpdatedAt))
	if err != nil {
		return err
	}
	if !v.CompletedAt.IsZero() {
		return s.archive(ctx, tx, v)
	}
	return s.createActions(ctx, tx, x, m, dest, d.Before.ID)
}

func (s *Store) createActions(
	ctx context.Context, tx *gorm.DB, x *wf.Execution, m *prepared, dest wf.Destinations, stateID string,
) error {
	for i := range x.Actions {
		if err := s.actionRow(tx, &x.Actions[i], m.actions[i], stateID); err != nil {
			return err
		}
		if err := s.ownAction(ctx, tx, &x.Actions[i], dest); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) actionRow(tx *gorm.DB, a *wf.Action, m sealed, stateID string) error {
	v := a.View
	d := a.Dispatch
	next := v.CreatedAt
	var review any
	switch a.Intent.Kind {
	case ruleengine.ManagedSignal:
		if v.Status == wf.Waiting {
			review = stateID
			next = next.Add(time.Second)
		}
	case ruleengine.Delay:
		next = v.Deadline
	case ruleengine.Notify, ruleengine.Sink, ruleengine.Subscription:
		next = next.Add(time.Second)
	default:
	}
	err := one(tx.Exec(`INSERT INTO rule_action(id,tenant_id,execution_id,node_id,kind,work_class,
        step_path,request_id,status,reason,revision,deadline_at,next_attempt_at,material,material_digest,
        key_version,review_key,created_at,updated_at)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`, v.ID, d.TenantID, v.ExecutionID, v.NodeID, v.Kind,
		workClass(a.Intent.Kind), v.StepPath, d.RequestID, v.Status, v.Reason, v.Revision, v.Deadline, next,
		m.cipher, m.digest[:], m.version, review, v.CreatedAt, v.UpdatedAt))
	if err != nil {
		return err
	}
	err = one(tx.Exec(`INSERT INTO rule_branch(id,tenant_id,execution_id,branch_path,action_id,completion,
        created_at,updated_at)
        VALUES (?,?,?,?,?,?,?,?)`, s.id(), d.TenantID, v.ExecutionID, v.StepPath, v.ID, a.Intent.Completion,
		v.CreatedAt, v.UpdatedAt))
	if err != nil {
		return err
	}
	return s.scope(tx, d, v.CreatedAt)
}

func workClass(kind ruleengine.ActionKind) string {
	switch {
	case wf.IsCommand(kind):
		return "COMMAND"
	case kind == ruleengine.Script:
		return "SCRIPT"
	case kind == ruleengine.Delay || kind == ruleengine.Notify || kind == ruleengine.Sink ||
		kind == ruleengine.Subscription:
		return "RECEIPT"
	default:
		return "ACTION"
	}
}

func (s *Store) scope(tx *gorm.DB, d wf.Dispatch, at time.Time) error {
	for _, v := range d.Members {
		if v.DeviceID == "" {
			continue
		}
		err := one(tx.Exec(`INSERT INTO rule_action_scope(id,tenant_id,action_id,role,binding_id,binding_revision,
            selector_id,device_id,membership_segment_id,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)`,
			s.id(), d.TenantID, d.ActionID, v.Role, v.BindingID, v.BindingRevision, nullID(v.SelectorID), v.DeviceID,
			v.MembershipSegmentID, at, at))
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) ownAction(ctx context.Context, tx *gorm.DB, a *wf.Action, dest wf.Destinations) error {
	if a.PreparationFailure != "" {
		return nil
	}
	switch a.Intent.Kind {
	case ruleengine.Sink:
		return freezeDestination(ctx, tx, dest.Sink, a.Dispatch)
	case ruleengine.Subscription:
		return freezeDestination(ctx, tx, dest.Subscription, a.Dispatch)
	case ruleengine.Notify:
		return s.notify(ctx, tx, a)
	case ruleengine.Signal, ruleengine.ManagedSignal:
		if a.View.Status == wf.Waiting || a.Evidence.Kind == "OFFLINE_DURATION" && a.Intent.Signal == "RAISE" {
			return s.sequence(tx, a, a.View.CreatedAt, 0)
		}
		return s.signal(tx, a, a.View.CreatedAt)
	case ruleengine.Delay:
		return s.delay(tx, a)
	default:
		return nil
	}
}

func (s *Store) logAction(tx *gorm.DB, a wf.Action, operation, status, reason string, at time.Time) error {
	return one(tx.Exec(`INSERT INTO rule_execution_log(id,tenant_id,execution_id,action_id,revision,
        operation,status,reason,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?)`, s.id(), a.Dispatch.TenantID,
		a.View.ExecutionID, a.View.ID, a.View.Revision, operation, status, reason, at, at))
}

func freezeDestination(ctx context.Context, tx *gorm.DB, port wf.Destination, d wf.Dispatch) error {
	if err := tx.SavePoint("freeze_destination").Error; err != nil {
		return err
	}
	err := port.Freeze(ctx, d)
	if err == nil {
		return tx.Exec("RELEASE SAVEPOINT freeze_destination").Error
	}
	reason := errorx.ReasonOf(err)
	switch reason {
	case "RULE_SINK_QUOTA":
		reason = "TARGET_QUOTA"
	case "RULE_SUBSCRIPTION_QUOTA":
		reason = "TARGET_QUOTA"
	case "RULE_SUBSCRIPTION_RANGE_INVALID", "PRECONDITION_FAILED", "NOT_FOUND", "PERMISSION_DENIED":
	case "RULE_SINK_STATE_INVALID", "RULE_SINK_NOT_FOUND", "RULE_SINK_ENDPOINT_INVALID", "RULE_SINK_UNVERIFIED":
	default:
		return err
	}
	if err := tx.RollbackTo("freeze_destination").Error; err != nil {
		return err
	}
	if err := tx.Exec("RELEASE SAVEPOINT freeze_destination").Error; err != nil {
		return err
	}
	return one(tx.Exec("UPDATE rule_action SET prepare_failure=? WHERE tenant_id=? AND id=?", reason, d.TenantID,
		d.ActionID))
}
