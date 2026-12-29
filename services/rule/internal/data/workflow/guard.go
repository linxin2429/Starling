package workflow

import (
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// guard 以同一事务冻结根路径、规则级令牌与对象级冷却。恢复和回执不重复扣费。
func (s *Store) guard(tx *gorm.DB, d *wf.Decision, repeated bool, at time.Time) error {
	v := &d.Execution.View
	var err error
	why := "FEEDBACK_LOOP"
	if !repeated {
		why, err = s.admit(tx, d.Binding, v.ObjectID, d.After.Recovery, at)
		if err != nil || why == "" {
			return err
		}
		if allowReview(d) {
			var outstanding int64
			if err := tx.Table("rule_action").Where("tenant_id=? AND review_key=?", v.TenantID,
				d.Before.ID).Count(&outstanding).Error; err != nil {
				return err
			}
			if outstanding == 0 {
				a := &d.Execution.Actions[0]
				a.View.Status, a.View.Reason = wf.Waiting, why
				return nil
			}
		}
	}
	v.ActionCount = 0
	v.CompletedAt, v.Status, v.Reason = at, wf.Skipped, why
	d.Execution.Cursor = nil
	d.Execution.Actions = nil
	return nil
}

func allowReview(d *wf.Decision) bool {
	if !d.After.Next.Active || d.Before.ID == "" || len(d.Execution.Actions) != 1 {
		return false
	}
	a := d.Execution.Actions[0]
	return a.Intent.Kind == ruleengine.ManagedSignal && a.Intent.Signal == "RAISE"
}

type pathStep struct{ RuleID, BindingID, ObjectID, Branch string }

func pathOrigin(in wf.Input) string {
	switch {
	case in.Parent != nil:
		return in.Parent.ActionID
	case in.Command != nil:
		return in.Command.ActionID
	default:
		return in.AlarmActionID
	}
}

// 只沿受信动作反查父执行，两个并行分支可以调用相同子场景。
// 加入输入 MID 无法识别换了事件 ID 的回流，因此仅把固定的路径标识加入摘要。
func ancestry(tx *gorm.DB, v wf.ExecutionView, in wf.Input) ([]pathStep, bool, error) {
	if v.Hop == 0 {
		return nil, true, nil
	}
	origin := pathOrigin(in)
	if origin == "" {
		return nil, false, nil
	}
	var p struct {
		Lineage, PathDigest []byte
		StepPath            string
	}
	q := tx.Raw(`SELECT p.lineage,p.path_digest,a.step_path
 FROM rule_action a JOIN rule_path p ON p.tenant_id=a.tenant_id AND p.execution_id=a.execution_id
 WHERE a.tenant_id=? AND a.id=? AND p.root_mid=?`, v.TenantID, origin, v.RootMID).Scan(&p)
	if q.Error != nil || q.RowsAffected != 1 {
		return nil, false, q.Error
	}
	var steps []pathStep
	if !validDigest(p.Lineage, p.PathDigest) || json.Unmarshal(p.Lineage, &steps) != nil ||
		len(steps) == 0 || len(steps) > 8 || p.StepPath == "" {
		return nil, false, corrupt()
	}
	for _, step := range steps {
		if step.RuleID == v.RuleID && step.BindingID == v.BindingID && step.ObjectID == v.ObjectID {
			return nil, false, nil
		}
	}
	steps[len(steps)-1].Branch = p.StepPath
	return steps, true, nil
}

func (s *Store) repeated(tx *gorm.DB, v wf.ExecutionView, in wf.Input, at time.Time) (bool, error) {
	steps, ok, err := ancestry(tx, v, in)
	if err != nil || !ok {
		return !ok, err
	}
	// 历史转发限于无状态 Sink 和 Subscription。同根的不同采样组可分别投递，普通反馈路径不变。
	steps = append(steps, pathStep{
		RuleID: v.RuleID, BindingID: v.BindingID, ObjectID: v.ObjectID, Branch: in.HistoryBranch(),
	})
	path, err := encode(steps)
	if err != nil {
		return false, err
	}
	d := sha256.Sum256(path)
	q := tx.Exec(`INSERT INTO rule_path (id,tenant_id,root_mid,binding_id,object_id,path_digest,input_mid,
        execution_id,lineage,created_at,updated_at)
        VALUES (?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT (tenant_id,root_mid,binding_id,object_id,path_digest) DO NOTHING`,
		s.id(), v.TenantID, v.RootMID, v.BindingID, v.ObjectID, d[:], v.InputMID, v.ID, path, at, at)
	return q.RowsAffected == 0, q.Error
}

type guardRow struct {
	ID                  string
	AccountedAt, LastAt time.Time
	Tokens              int64
}

func (s *Store) guardRow(tx *gorm.DB, tenant, kind, owner, object string, at time.Time) (guardRow, error) {
	var row guardRow
	err := one(tx.Raw(`INSERT INTO rule_guard (id,tenant_id,kind,owner_id,object_id,created_at,updated_at)
        VALUES (?,?,?,?,?,?,?) ON CONFLICT (tenant_id,kind,owner_id,object_id)
        DO UPDATE SET updated_at=excluded.updated_at RETURNING id,accounted_at,tokens,last_at`,
		s.id(), tenant, kind, owner, object, at, at).Scan(&row))
	return row, err
}

func (s *Store) admit(tx *gorm.DB, b wf.Binding, object string, recovery bool, at time.Time) (string, error) {
	if recovery {
		return "", nil
	}
	rate, err := s.guardRow(tx, b.TenantID, "RATE", b.RuleID, b.RuleID, at)
	if err != nil {
		return "", err
	}
	var cold guardRow
	if b.Definition.Guard.Cooldown > 0 {
		cold, err = s.guardRow(tx, b.TenantID, "COOLDOWN", b.BindingID, object, at)
		if err != nil {
			return "", err
		}
	}
	after, last, why := b.Plan.Admit(at, ruleengine.Budget{At: rate.AccountedAt, NanoTokens: rate.Tokens},
		cold.LastAt, false)
	if why != "" {
		return why, nil
	}
	err = one(tx.Exec(`UPDATE rule_guard SET accounted_at=?,tokens=? WHERE tenant_id=? AND id=?`,
		after.At, after.NanoTokens, b.TenantID, rate.ID))
	if err != nil || cold.ID == "" {
		return "", err
	}
	return "", one(tx.Exec("UPDATE rule_guard SET last_at=? WHERE tenant_id=? AND id=?", last, b.TenantID, cold.ID))
}

// NumberSignal 离线复核成功或首次触发重新获准后，核实同一活动段仍存在才分配序号。
func (s *Store) NumberSignal(ctx context.Context, a wf.Action, b wf.Binding, catalog wf.Catalog) (wf.Action, error) {
	material, err := s.transferMaterial(ctx, &a, b)
	if err != nil {
		return a, err
	}
	at := s.now()
	err = s.transaction(ctx, b.TenantID, func(ctx context.Context, tx *gorm.DB) error {
		if err := catalog.Lock(ctx, b.TenantID, []wf.Binding{b}); err != nil {
			return err
		}
		if err := s.reviewSignal(tx, &a, b, at); err != nil {
			return err
		}
		if err := s.signal(tx, &a, at); err != nil {
			return err
		}
		if material.cipher != nil {
			if err := one(tx.Exec(`UPDATE rule_action SET material=?,material_digest=?,key_version=?
 WHERE tenant_id=? AND id=?`,
				material.cipher, material.digest[:], material.version, b.TenantID, a.View.ID)); err != nil {
				return err
			}
		}
		return one(tx.Exec(`UPDATE rule_action SET review_key=NULL,review_cursor_id=NULL,updated_at=?
 WHERE tenant_id=? AND id=?`, at, b.TenantID, a.View.ID))
	})
	return a, err
}

func (s *Store) reviewSignal(tx *gorm.DB, a *wf.Action, b wf.Binding, at time.Time) error {
	var state struct{ ID string }
	q := tx.Raw(`SELECT s.id FROM rule_state s JOIN rule_state_head h ON h.tenant_id=s.tenant_id AND h.state_id=s.id
            WHERE h.tenant_id=? AND h.binding_id=? AND h.object_id=? AND h.state_epoch=? AND s.active
              AND s.started_at IS NOT DISTINCT FROM ? FOR UPDATE OF h,s`,
		b.TenantID, b.BindingID, a.Dispatch.ObjectID, a.Evidence.StateEpoch,
		nullTime(a.Evidence.First)).Scan(&state)
	if q.Error != nil {
		return q.Error
	}
	if state.ID == "" || !at.Before(a.Dispatch.Deadline) {
		return errorx.FailedPrecondition("RULE_STALE_SIGNAL", "活动段已失效")
	}
	var work struct{ ReviewKey string }
	if err := one(tx.Raw(`SELECT a.review_key FROM rule_action a JOIN rule_signal_cursor c ON
   c.tenant_id=a.tenant_id AND c.id=a.review_cursor_id WHERE a.tenant_id=? AND a.id=? AND a.revision=?
   AND a.lease=? AND a.lease_until>? AND NOT a.armed AND c.policy_id=? AND c.policy_revision=?
   AND c.state_epoch=? FOR UPDATE OF a`,
		b.TenantID, a.View.ID, a.View.Revision, a.Lease, at, b.PolicyID, b.PolicyRevision,
		a.Evidence.StateEpoch).Scan(&work)); err != nil {
		return err
	}
	if work.ReviewKey != "" {
		why, err := s.admit(tx, b, a.Dispatch.ObjectID, false, at)
		if err != nil {
			return err
		}
		if why != "" {
			return unavailable("托管动作等待额度")
		}
	}
	return nil
}

func (s *Store) transferMaterial(ctx context.Context, a *wf.Action, b wf.Binding) (sealed, error) {
	d := &a.Dispatch
	if d.TargetRevision == b.PolicyRevision {
		return sealed{}, nil
	}
	if b.PolicyRevision != a.ReviewRevision || d.TargetRevision >= b.PolicyRevision ||
		d.DestinationID != b.PolicyID || a.Armed || len(a.Wire) != 0 {
		return sealed{}, corrupt()
	}
	d.TargetRevision, d.VersionID, d.BindingRevision = b.PolicyRevision, b.VersionID, b.BindingRevision
	d.Grant, d.ScopeRevision, d.Members = b.Grant, b.ScopeRevision, b.Members
	payload, err := encode(a)
	if err != nil {
		return sealed{}, err
	}
	return s.seal(ctx, aad(d.TenantID, "rule_action", "material", a.View.ID), payload)
}
