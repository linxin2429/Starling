package workflow

import (
	"bytes"
	"context"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// Receive 将可信通知回执按原动作推进，不能用乱序低修订回滚已核实事实。
func (s *Store) Receive(ctx context.Context, f wf.Feedback) error {
	a, err := s.Action(ctx, f.TenantID, f.ActionID)
	if err != nil {
		return err
	}
	d := a.Dispatch
	if a.Intent.Kind != ruleengine.Notify || a.NotificationID != f.Result.DownstreamID ||
		d.DestinationID != f.RouteID || d.TargetRevision != f.RouteRevision ||
		f.RootMID != "" && f.RootMID != d.RootMID || f.CausationMID != "" && f.CausationMID != d.CausationMID ||
		f.Hop != 0 && f.Hop != d.Hop {
		return corrupt()
	}
	return s.transaction(ctx, f.TenantID, func(ctx context.Context, tx *gorm.DB) error {
		if _, err := mark(ctx, tx, f.Consumer, f.MID); err != nil {
			return err
		}
		return s.feedback(tx, f, s.now())
	})
}

func (s *Store) verifyCommand(ctx context.Context, in wf.Input) error {
	c := in.Command
	if c == nil || c.ActionID == "" {
		return nil
	}
	ev := in.Envelope
	a, err := s.Action(ctx, ev.TenantID, c.ActionID)
	if err != nil {
		return err
	}
	d := a.Dispatch
	if !wf.IsCommand(a.Intent.Kind) || !a.Armed || d.DestinationID != ev.DeviceID || d.RootMID != ev.RootMID ||
		d.CausationMID != ev.CausationMID || int(d.Hop) != ev.Hop || a.View.DownstreamID != "" &&
		a.View.DownstreamID != c.ID {
		return corrupt()
	}
	return nil
}

func (s *Store) commandInput(tx *gorm.DB, b wf.Batch, inputID string) (bool, error) {
	in := b.Input
	c, ev := in.Command, in.Envelope
	if c.ActionID != "" {
		f := wf.Feedback{
			TenantID: ev.TenantID, ActionID: c.ActionID, MID: ev.MID, Kind: "COMMAND", Digest: in.Digest,
			Result: commandResult(in),
		}
		if err := s.feedback(tx, f, b.At); err != nil {
			return false, err
		}
	}
	if ev.TerminalRevision == 0 {
		return false, nil
	}
	err := one(tx.Exec(`INSERT INTO rule_command_fact(id,tenant_id,command_mid,device_id,action_id,state,
        terminal_revision,
        finished_at,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?) ON CONFLICT (tenant_id,command_mid) DO UPDATE
        SET updated_at=excluded.updated_at,finished_at=COALESCE(rule_command_fact.finished_at,excluded.finished_at)
        WHERE rule_command_fact.device_id=excluded.device_id AND rule_command_fact.action_id IS NOT DISTINCT FROM
        excluded.action_id
          AND rule_command_fact.state=excluded.state AND rule_command_fact.terminal_revision=excluded.terminal_revision
          AND (rule_command_fact.finished_at IS NULL OR excluded.finished_at IS NULL OR
        rule_command_fact.finished_at=excluded.finished_at)`,
		s.id(), ev.TenantID, c.ID, ev.DeviceID, nullID(c.ActionID), ev.State, ev.TerminalRevision,
		nullTime(c.FinishedAt), b.At, b.At))
	if err != nil {
		return false, err
	}
	if ev.TerminalRevision != ev.Revision {
		return false, nil
	}
	return s.originalTerminal(tx, b, inputID)
}

func (s *Store) originalTerminal(tx *gorm.DB, b wf.Batch, inputID string) (bool, error) {
	in, ev := b.Input, b.Input.Envelope
	c := in.Command
	fact, err := encode(c)
	if err != nil {
		return false, err
	}
	disposition := wf.Skipped
	if b.TriggerCommand {
		disposition = "EVALUATED"
	}
	q := tx.Exec(`INSERT INTO rule_command_terminal(id,tenant_id,command_mid,input_mid,terminal_revision,finish_time,
        status,evidence,wire_digest,disposition,input_id,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)
        ON CONFLICT (tenant_id,command_mid) DO NOTHING`, s.id(), ev.TenantID, c.ID, ev.MID, ev.TerminalRevision,
		nullTime(c.FinishedAt), ev.State, fact, in.Digest[:], disposition, inputID, b.At, b.At)
	if q.Error != nil || q.RowsAffected == 1 {
		return q.RowsAffected == 1, q.Error
	}
	var saved struct{ WireDigest []byte }
	if err := tx.Raw("SELECT wire_digest FROM rule_command_terminal WHERE tenant_id=? AND command_mid=?",
		ev.TenantID, c.ID).
		Scan(&saved).Error; err != nil {
		return false, err
	}
	if !bytes.Equal(saved.WireDigest, in.Digest[:]) {
		return false, corrupt()
	}
	return false, nil
}

func commandResult(in wf.Input) wf.Result {
	ev, c := in.Envelope, in.Command
	return wf.Result{
		DownstreamID: c.ID, Revision: ev.Revision, AcceptedAt: c.CreatedAt, CompletedAt: c.FinishedAt,
		Reason: c.ErrorReason, Status: wf.CommandOutcome(*c, ev),
	}
}

func (s *Store) feedback(tx *gorm.DB, f wf.Feedback, at time.Time) error {
	raw, err := encode(f.Result)
	if err != nil {
		return err
	}
	q := tx.Exec(`INSERT INTO rule_feedback(id,tenant_id,source_kind,source_id,action_id,revision,input_mid,wire_digest,
        result,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?)
        ON CONFLICT (tenant_id,source_kind,source_id) DO UPDATE SET revision=excluded.revision,
        input_mid=excluded.input_mid,
        wire_digest=excluded.wire_digest,result=excluded.result,updated_at=excluded.updated_at
        WHERE rule_feedback.action_id=excluded.action_id AND rule_feedback.revision<excluded.revision`,
		s.id(), f.TenantID, f.Kind, f.Result.DownstreamID, f.ActionID, f.Result.Revision, f.MID, f.Digest[:], raw,
		at, at)
	if q.Error != nil {
		return q.Error
	}
	if q.RowsAffected == 0 {
		var saved struct {
			ActionID   string
			Revision   int64
			WireDigest []byte
		}
		err = tx.Raw(`SELECT action_id,revision,wire_digest FROM rule_feedback WHERE tenant_id=? AND source_kind=?
        AND source_id=?`,
			f.TenantID, f.Kind, f.Result.DownstreamID).Scan(&saved).Error
		if err != nil {
			return err
		}
		if saved.ActionID != f.ActionID || saved.Revision == f.Result.Revision && !bytes.Equal(saved.WireDigest,
			f.Digest[:]) {
			return corrupt()
		}
		return nil
	}
	q = tx.Exec(`UPDATE rule_action SET next_attempt_at=?,work_class='RECEIPT',updated_at=?
        WHERE tenant_id=? AND id=? AND downstream_revision<?`, at, at, f.TenantID, f.ActionID, f.Result.Revision)
	if q.Error != nil || q.RowsAffected != 0 {
		return q.Error
	}
	return checkAppliedReceipt(tx, f)
}

// RPC 已先提交相同修订时，原始事件还必须与已核实的下游结论一致。
// 本地超时和人工重试不是新的权威结果，不据此判定同修订冲突。
func checkAppliedReceipt(tx *gorm.DB, f wf.Feedback) error {
	r := f.Result
	var previous struct{ DownstreamID, Status, Reason string }
	q := tx.Raw(`SELECT downstream_id,status,reason FROM rule_action
 WHERE tenant_id=? AND id=? AND downstream_revision=? AND retry_id IS NULL AND reason<>'UNCONFIRMED'`,
		f.TenantID, f.ActionID, r.Revision).Scan(&previous)
	if q.Error != nil || q.RowsAffected == 0 {
		return q.Error
	}
	if previous.DownstreamID != r.DownstreamID || previous.Status != r.Status || previous.Reason != r.Reason {
		return corrupt()
	}
	return nil
}
