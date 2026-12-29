package workflow

import (
	"context"
	"encoding/json/v2"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

type actionRow struct {
	ReviewRevision int64
	wf.ActionView
	RetryID, AttemptID               string
	PrepareFailure                   string
	Lease                            int64
	Armed                            bool
	ReconcileUntil                   time.Time
	Material, MaterialDigest, Signal []byte
}

func actionRows(tx *gorm.DB, tenant string, ids []string, onlySignal bool) ([]actionRow, error) {
	var rows []actionRow
	q := tx.Table("rule_action a").Select(actionColumns+`,a.retry_id,a.attempt_id,a.lease,a.armed,a.reconcile_until,
        a.material,a.material_digest,a.prepare_failure,
        sg.signal,rc.policy_revision AS review_revision`).
		Joins("LEFT JOIN rule_signal_cursor rc ON rc.tenant_id=a.tenant_id AND rc.id=a.review_cursor_id").
		Joins("LEFT JOIN rule_alarm_signal sg ON sg.tenant_id=a.tenant_id AND sg.action_id=a.id").
		Where("a.tenant_id=? AND a.id IN ?", tenant, ids)
	if onlySignal {
		q = q.Where("sg.action_id IS NOT NULL AND NOT sg.skipped AND a.armed AND a.kind IN ('SIGNAL','MANAGED_SIGNAL')")
	}
	err := q.Order("a.next_attempt_at,a.id").Scan(&rows).Error
	return rows, err
}

func (s *Store) decodeAction(ctx context.Context, tenant string, row actionRow) (wf.Action, error) {
	var a wf.Action
	plain, err := s.open(ctx, aad(tenant, "rule_action", "material", row.ID), row.Material)
	if err != nil {
		return a, err
	}
	if !validDigest(plain, row.MaterialDigest) || json.Unmarshal(plain, &a) != nil ||
		a.Dispatch.TenantID != tenant || a.View.ID != row.ID || a.Dispatch.ActionID != row.ID ||
		a.View.ExecutionID != row.ExecutionID ||
		a.Intent.Path != row.StepPath || string(a.Intent.Kind) != row.Kind {
		return wf.Action{}, corrupt()
	}
	a.View = row.ActionView
	a.ReviewRevision = row.ReviewRevision
	if row.PrepareFailure != "" {
		a.PreparationFailure = row.PrepareFailure
	}
	a.Lease, a.AttemptID, a.Armed, a.RetryID, a.ReconcileUntil = row.Lease, row.AttemptID, row.Armed, row.RetryID,
		row.ReconcileUntil
	if len(row.Signal) > 0 {
		a.Wire = row.Signal
	}
	return a, nil
}

// Action 在事务外解封原始材料，并以租户、动作和分支路径确认身份。
func (s *Store) Action(ctx context.Context, tenant, id string) (wf.Action, error) {
	var rows []actionRow
	err := s.transaction(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		var err error
		rows, err = actionRows(tx, tenant, []string{id}, false)
		return err
	})
	if err != nil {
		return wf.Action{}, err
	}
	if len(rows) != 1 {
		return wf.Action{}, missing()
	}
	return s.decodeAction(ctx, tenant, rows[0])
}

// Claim 只认领空闲槽位，过期租约沿用原动作与外发不确定标志。
func (s *Store) Claim(ctx context.Context, tenant, class string, limit int) ([]wf.Action, error) {
	if limit < 1 {
		return nil, nil
	}
	now := s.now()
	var rows []actionRow
	err := s.claimTransaction(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		rows = nil
		var ids []string
		err := tx.Raw(`SELECT id FROM rule_action WHERE tenant_id=? AND work_class=? AND next_attempt_at<=?
            AND (lease_until IS NULL OR lease_until<=?) ORDER BY next_attempt_at,id LIMIT ? FOR UPDATE SKIP LOCKED`,
			tenant, class, now, now, min(limit, 32)).Scan(&ids).Error
		if err != nil || len(ids) == 0 {
			return err
		}
		for _, id := range ids {
			err = one(tx.Exec(`UPDATE rule_action SET lease=lease+1,lease_until=?,attempt_id=?,attempts=attempts+1,
                updated_at=? WHERE tenant_id=? AND id=?`, now.Add(leaseDuration), s.id(), now, tenant, id))
			if err != nil {
				return err
			}
		}
		rows, err = actionRows(tx, tenant, ids, false)
		return err
	})
	if err != nil {
		return nil, err
	}
	out := make([]wf.Action, len(rows))
	for i := range rows {
		row := rows[i]
		out[i], err = s.decodeAction(ctx, tenant, row)
		if err != nil {
			return nil, err
		}
	}
	return out, nil
}

// Arm 在实际 RPC 前持久化可能外发的证据，超时和进程崩溃后先查原业务键。
func (s *Store) Arm(ctx context.Context, a wf.Action) error {
	now := s.now()
	return s.transaction(ctx, a.Dispatch.TenantID, func(_ context.Context, tx *gorm.DB) error {
		err := one(tx.Exec(`UPDATE rule_action SET armed=true,updated_at=? WHERE tenant_id=? AND id=? AND lease=?
            AND revision=? AND attempt_id=? AND lease_until>? AND deadline_at>?`, now, a.Dispatch.TenantID, a.View.ID,
			a.Lease, a.View.Revision, a.AttemptID, now, now))
		if err != nil {
			return err
		}
		return s.logAction(tx, a, "ISSUE", a.View.Status, "", now)
	})
}

// DeferAction 持久退避并释放租约。回执已到达时优先立即核实。
func (s *Store) DeferAction(ctx context.Context, a wf.Action, next time.Time, reason string) error {
	now := s.now()
	return s.transaction(ctx, a.Dispatch.TenantID, func(_ context.Context, tx *gorm.DB) error {
		err := one(tx.Exec(`UPDATE rule_action a SET lease_until=NULL,updated_at=?,next_attempt_at=CASE
                WHEN EXISTS(SELECT 1 FROM rule_feedback f WHERE f.tenant_id=a.tenant_id AND f.action_id=a.id
                    AND f.revision>a.downstream_revision) THEN ?::timestamptz
                WHEN a.status NOT IN ('READY','WAITING','ACCEPTED') AND a.reconcile_until<=? THEN NULL ELSE
        ?::timestamptz END
            WHERE tenant_id=? AND id=? AND revision=? AND lease=? AND attempt_id=? AND lease_until>?`,
			now, now, now, next, a.Dispatch.TenantID, a.View.ID, a.View.Revision, a.Lease, a.AttemptID, now))
		if err != nil || reason == "" {
			return err
		}
		return s.logAction(tx, a, "DEFER", a.View.Status, reason, now)
	})
}

// Progress 只读原执行和更高修订的可信回执，外层据此计算候选后续动作。
func (s *Store) Progress(ctx context.Context, a wf.Action) (wf.Execution, *wf.Result, error) {
	tenant := a.Dispatch.TenantID
	var row executionRow
	var feedback struct{ Result []byte }
	err := s.transaction(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		stmt := tx.Table("rule_execution e").Select(executionColumns+`,e.cursor_cipher,e.input_id,
 CASE WHEN e.source_kind='RAW' AND e.cursor_cipher IS NOT NULL THEN i.frame_cipher END AS frame_cipher`).
			Joins("JOIN rule_input i ON i.tenant_id=e.tenant_id AND i.id=e.input_id").
			Joins("JOIN rule_action a ON a.tenant_id=e.tenant_id AND a.execution_id=e.id").
			Where("e.tenant_id=? AND e.id=? AND a.id=? AND a.revision=? AND a.lease=? AND a.lease_until>?",
				tenant, a.View.ExecutionID, a.View.ID, a.View.Revision, a.Lease, s.now())
		if err := one(stmt.Scan(&row)); err != nil {
			return err
		}
		return tx.Raw(`SELECT result FROM rule_feedback WHERE tenant_id=? AND action_id=? AND revision>?`,
			tenant, a.View.ID, a.View.DownstreamRevision).Scan(&feedback).Error
	})
	if err != nil {
		return wf.Execution{}, nil, err
	}
	v, err := row.view()
	if err != nil {
		return wf.Execution{}, nil, err
	}
	x := wf.Execution{View: v}
	if len(row.FrameCipher) > 0 {
		data, e := s.open(ctx, aad(tenant, "rule_input", "frame", row.InputID), row.FrameCipher)
		if e != nil {
			return x, nil, e
		}
		var frame frozenInput
		if json.Unmarshal(data, &frame) != nil {
			return x, nil, corrupt()
		}
		x.Raw = frame.Raw
	}
	if len(row.CursorCipher) > 0 {
		b, e := s.open(ctx, aad(tenant, "rule_execution", "cursor", row.ID), row.CursorCipher)
		if e != nil {
			return x, nil, e
		}
		x.Cursor = &ruleengine.Cursor{}
		if e = x.Cursor.UnmarshalBinary(b); e != nil {
			return x, nil, corrupt()
		}
	}
	if len(feedback.Result) == 0 {
		return x, nil, nil
	}
	var r wf.Result
	if json.Unmarshal(feedback.Result, &r) != nil || r.Revision <= a.View.DownstreamRevision {
		return x, nil, corrupt()
	}
	return x, &r, nil
}

// ManagedActions 以单次租户查询读取原始信号。解封与批量核权在事务外完成。
func (s *Store) ManagedActions(ctx context.Context, tenant string, ids []string) (map[string]wf.Dispatch, error) {
	var rows []actionRow
	err := s.transaction(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		var e error
		rows, e = actionRows(tx, tenant, ids, true)
		return e
	})
	if err != nil {
		return nil, err
	}
	out := make(map[string]wf.Dispatch, len(rows))
	for i := range rows {
		a, e := s.decodeAction(ctx, tenant, rows[i])
		if e != nil {
			return nil, e
		}
		d := a.Dispatch
		d.ReadOnly = true
		d.Deadline = s.now().Add(time.Second)
		out[a.View.ID] = d
	}
	return out, nil
}
