package workflow

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"

	"gorm.io/gorm"

	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// Committed 对照不可变载荷摘要读取原决定。重投时不重读别的可变依赖。
func (s *Store) Committed(ctx context.Context, in wf.Input) (wf.CommitResult, bool, error) {
	var result wf.CommitResult
	err := s.transaction(ctx, in.Envelope.TenantID, func(_ context.Context, tx *gorm.DB) error {
		var err error
		result, err = committed(tx, in)
		return err
	})
	return result, result.Duplicate, err
}

// CommittedHistory 在一次只读查询中核对整条补传的已提交组。并发重投仍由提交事务去重。
func (s *Store) CommittedHistory(ctx context.Context, in wf.Input, mids []string) (map[string]bool, error) {
	var done map[string]bool
	tenant := in.Envelope.TenantID
	err := s.transaction(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
		var rows []struct {
			InputMID    string `gorm:"column:input_mid"`
			InputDigest []byte
		}
		const query = `SELECT input_mid,input_digest FROM rule_input
            WHERE tenant_id=? AND consumer=? AND input_mid IN ?`
		if err := tx.Raw(query, tenant, in.Consumer, mids).Scan(&rows).Error; err != nil {
			return err
		}
		done = make(map[string]bool, len(rows))
		for _, r := range rows {
			if !bytes.Equal(r.InputDigest, in.Digest[:]) {
				return corrupt()
			}
			done[r.InputMID] = true
		}
		return nil
	})
	return done, err
}

func committed(tx *gorm.DB, in wf.Input) (wf.CommitResult, error) {
	var row struct {
		ID          string
		InputDigest []byte
	}
	tenant := in.Envelope.TenantID
	q := tx.Raw(`SELECT id,input_digest FROM rule_input WHERE tenant_id=? AND consumer=? AND input_mid=?`,
		tenant, in.Consumer, in.Envelope.MID).Scan(&row)
	if q.Error != nil || q.RowsAffected == 0 {
		return wf.CommitResult{}, q.Error
	}
	if !bytes.Equal(row.InputDigest, in.Digest[:]) {
		return wf.CommitResult{}, corrupt()
	}
	views, err := executions(tx, wf.Query{TenantID: tenant, All: true, Limit: 65}, row.ID)
	if err != nil {
		return wf.CommitResult{}, err
	}
	return wf.CommitResult{Duplicate: true, Executions: views}, nil
}

// Commit 一次提交所有绑定的资格、状态、意图和证据，任何子项失败均不确认原输入。
func (s *Store) Commit(
	ctx context.Context, b wf.Batch, catalog wf.Catalog, dest wf.Destinations,
) (wf.CommitResult, error) {
	plan, err := s.prepare(ctx, b, dest)
	if err != nil {
		return wf.CommitResult{}, err
	}
	var out wf.CommitResult
	err = s.transaction(ctx, b.Input.Envelope.TenantID, func(ctx context.Context, tx *gorm.DB) error {
		var saveErr error
		out, saveErr = s.commit(ctx, tx, b, &plan, catalog, dest)
		if saveErr != nil || b.Input.Trigger == nil {
			return saveErr
		}
		if len(out.Executions) != 1 {
			return corrupt()
		}
		// API 业务去重键的执行引用随执行和原子动作清单一起可见。
		return catalog.CompleteInput(ctx, *b.Input.Trigger, out.Executions[0].ID)
	})
	if err != nil {
		return wf.CommitResult{}, err
	}
	if plan.applied {
		for i := range b.Items {
			d := &b.Items[i]
			if d.After.Changed && len(plan.entries[i].plain) > 0 {
				s.cacheState(ctx, d.After.Next, plan.entries[i].plain)
			}
			if d.Execution != nil && d.Execution.View.Status == wf.Skipped {
				s.Metrics.Guard(ctx, d.Execution.View.Reason)
			}
		}
	}
	return out, nil
}

func (s *Store) commit(
	ctx context.Context, tx *gorm.DB, b wf.Batch, p *inputPlan, catalog wf.Catalog, dest wf.Destinations,
) (wf.CommitResult, error) {
	in := b.Input
	ev := in.Envelope
	var result wf.CommitResult
	first, err := mark(ctx, tx, in.Consumer, ev.MID)
	if err != nil {
		return result, err
	}
	original, err := committed(tx, in)
	if err != nil || original.Duplicate {
		return original, err
	}
	if !first {
		return result, corrupt()
	}
	if err := catalog.Lock(ctx, ev.TenantID, p.bindings); err != nil {
		return result, err
	}
	// 同一目录代也可能包含未来切换。等待按锁内结算时刻选版，跨过上界须回滚并重选。
	if in.Wake != nil {
		now := s.now()
		for i := range p.bindings {
			if until := p.bindings[i].ValidUntil; !until.IsZero() && !now.Before(until) {
				return result, wf.Conflict()
			}
		}
	}
	applied, err := s.applyEvidence(tx, b, p.id)
	if err != nil {
		return result, err
	}
	if !applied {
		return result, saveInput(tx, b, p, false)
	}
	for i := range b.Items {
		d := &b.Items[i]
		if err := s.applyDecision(ctx, tx, b, p, i, catalog, dest); err != nil {
			return result, err
		}
		if d.Execution != nil {
			result.Executions = append(result.Executions, d.Execution.View)
		}
	}
	p.applied = true
	return result, saveInput(tx, b, p, true)
}

// 候选记录只写入经过冷却、预算和反馈环检查后真正提交的执行和动作。
func saveInput(tx *gorm.DB, b wf.Batch, p *inputPlan, applied bool) error {
	manifest := make([]selection, len(b.Items))
	for i := range b.Items {
		d := &b.Items[i]
		entry := &manifest[i]
		source := &d.Binding
		if d.Selected != nil {
			source = d.Selected
		}
		entry.BindingID, entry.VersionID = source.BindingID, source.VersionID
		entry.Revision = source.BindingRevision
		if source.Retired {
			entry.Reason = "RETIRED_STATE"
		}
		if applied && d.Execution != nil {
			entry.ExecutionID = d.Execution.View.ID
			for j := range d.Execution.Actions {
				entry.Actions = append(entry.Actions, d.Execution.Actions[j].View.ID)
			}
		}
	}
	payload, err := encode(manifest)
	if err != nil {
		return err
	}
	decision := sha256.Sum256(payload)
	ev := b.Input.Envelope
	var generation int64
	if len(p.bindings) > 0 {
		generation = p.bindings[0].CatalogGeneration
	}
	return one(tx.Exec(`INSERT INTO rule_input (id,tenant_id,consumer,input_mid,root_mid,causation_mid,hop,object_type,
        object_id,received_at,catalog_generation,input_digest,decision_digest,candidates,frame_cipher,key_version,
        created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`, p.id, ev.TenantID, b.Input.Consumer,
		ev.MID,
		cmp.Or(ev.RootMID, ev.MID), nullID(ev.CausationMID), ev.Hop, b.Input.ObjectType, cmp.Or(ev.ObjectID,
			ev.DeviceID, ev.BindingID),
		ev.ReceiveTime, generation, b.Input.Digest[:], decision[:], payload, p.frame.cipher, p.frame.key(),
		b.At, b.At))
}

func (s *Store) applyEvidence(tx *gorm.DB, b wf.Batch, inputID string) (bool, error) {
	in := b.Input
	switch {
	case in.Command != nil:
		return s.commandInput(tx, b, inputID)
	case in.Wake != nil:
		return true, consumeWake(tx, *in.Wake, b.At)
	case in.AlarmSeq > 0:
		return true, consumeChange(tx, in, inputID, b.At)
	case in.Occurrence != nil:
		return true, consumeResult(tx, *in.Occurrence, b.At)
	default:
		return true, nil
	}
}

func (s *Store) applyDecision(
	ctx context.Context, tx *gorm.DB, b wf.Batch, p *inputPlan, i int, catalog wf.Catalog, dest wf.Destinations,
) error {
	d := &b.Items[i]
	if d.Binding.Retired {
		return nil
	}
	m := &p.entries[i]
	var repeated bool
	if d.Execution != nil {
		var err error
		repeated, err = s.repeated(tx, d.Execution.View, b.Input, b.At)
		if err != nil {
			return err
		}
		if repeated {
			d.After.Changed = false
			d.After.Timer = nil
		}
	}
	if err := s.applyState(tx, d, m, b.At); err != nil {
		return err
	}
	if d.After.Timer != nil {
		if err := s.setWait(tx, d, b.At); err != nil {
			return err
		}
	}
	if x := d.Execution; x != nil {
		if err := s.guard(tx, d, repeated, b.At); err != nil {
			return err
		}
		if err := s.startExecution(ctx, tx, p.id, d, m, dest); err != nil {
			return err
		}
		if d.Binding.Diagnostic {
			return catalog.Diagnose(ctx, x.View)
		}
	} else if d.Binding.Diagnostic {
		return catalog.Diagnose(ctx, diagnosticView(b, d))
	}
	return nil
}

func diagnosticView(b wf.Batch, d *wf.Decision) wf.ExecutionView {
	ev := b.Input.Envelope
	return wf.ExecutionView{
		TenantID: ev.TenantID, RuleID: d.Binding.RuleID, BindingID: d.Binding.BindingID,
		VersionID: d.Binding.VersionID, Trace: d.After.Trace, Status: wf.Skipped, InputMID: ev.MID,
		SourceKind: string(ev.Source),
		ObjectID:   cmp.Or(ev.ObjectID, ev.DeviceID, ev.BindingID), CreatedAt: b.At, UpdatedAt: b.At, CompletedAt: b.At,
	}
}
