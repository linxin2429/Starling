package workflow

import (
	"context"
	"crypto/sha256"
	"time"

	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// Schedule 与发布切换共用租户事务，首报和运行期等待使用独立的唤醒身份。
func (s *Store) Schedule(ctx context.Context, b wf.Binding, at time.Time, enabled bool) error {
	return s.transaction(ctx, b.TenantID, func(_ context.Context, tx *gorm.DB) error {
		source := b.Definition.Trigger.Kind
		if source == ruleengine.Cron || source == ruleengine.Aggregate {
			return s.scheduleCron(tx, b, at, enabled)
		}
		for _, n := range b.Definition.Nodes {
			if n.Window != nil && n.Window.Kind == ruleengine.Missing && n.Window.FirstGrace > 0 && enabled {
				return s.activate(tx, b, n.ID, at)
			}
		}
		if !enabled {
			return s.cancelBinding(tx, b, at)
		}
		return nil
	})
}

func (s *Store) activate(tx *gorm.DB, b wf.Binding, node string, at time.Time) error {
	devices := sourceIDs(b)
	for _, device := range devices {
		w := wf.Wake{
			WaitView: wf.WaitView{
				ID: s.id(), BindingID: b.BindingID, ObjectType: "DEVICE", ObjectID: device,
				StateEpoch: b.StateEpoch, NodeID: node, Kind: "wait", Status: wf.Activate, Generation: 1,
				FireAt: at, FireID: s.id(),
			},
			TenantID: b.TenantID, RuleID: b.RuleID, DeviceID: device, ProductID: b.ProductID,
			Source: b.Definition.Trigger.Kind, Operation: wf.Activate,
		}
		if err := s.saveWait(tx, w, s.id(), at, s.now()); err != nil {
			return err
		}
	}
	return nil
}

func sourceIDs(b wf.Binding) []string {
	if b.DeviceID != "" {
		return []string{b.DeviceID}
	}
	var ids []string
	for _, m := range b.Members {
		if m.Role == "SOURCE" {
			ids = append(ids, m.DeviceID)
		}
	}
	return ids
}

func (s *Store) cancelBinding(tx *gorm.DB, b wf.Binding, at time.Time) error {
	var rows []struct {
		ID         string
		Generation int64
		Status     string
	}
	q := tx.Raw(`SELECT id,generation,status FROM rule_wait WHERE tenant_id=? AND binding_id=? AND kind='wait'
        AND (?::uuid IS NULL OR device_id=?) AND (?::uuid IS NULL OR state_epoch=?)
        AND status NOT IN ('SETTLED','CANCELED','BLOCKED') ORDER BY id FOR UPDATE`,
		b.TenantID, b.BindingID, nullID(b.DeviceID), nullID(b.DeviceID),
		nullID(b.StateEpoch), nullID(b.StateEpoch)).Scan(&rows)
	if q.Error != nil {
		return q.Error
	}
	for _, row := range rows {
		if err := s.cancelWait(tx, b.TenantID, row.ID, row.Generation, row.Status != wf.Activate, at); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) setWait(tx *gorm.DB, d *wf.Decision, at time.Time) error {
	timer := d.After.Timer
	k := d.After.Next.Key
	id := d.Before.WaitID
	if timer.Cancel {
		return s.cancelWait(tx, k.TenantID, id, timer.Generation, true, at)
	}
	b := d.Binding
	w := wf.Wake{
		WaitView: wf.WaitView{
			ID: id, BindingID: k.BindingID, ObjectType: k.ObjectType, ObjectID: k.ObjectID, StateEpoch: k.Epoch,
			NodeID: k.NodeID, Kind: "wait", Status: wf.Register, Generation: timer.Generation, FireAt: timer.FireTime,
		},
		TenantID: k.TenantID, RuleID: b.RuleID, ProductID: b.ProductID, DeviceID: b.DeviceID,
		Source: b.Definition.Trigger.Kind, Operation: wf.Register,
	}
	if k.ObjectType == "DEVICE" {
		w.DeviceID = k.ObjectID
	}
	return s.saveWait(tx, w, d.Before.ID, logicalTime(b, w), at)
}

func logicalTime(b wf.Binding, w wf.Wake) time.Time {
	for _, n := range b.Definition.Nodes {
		if n.ID == w.NodeID && n.Window != nil {
			delay := 5 * time.Second
			if n.Window.Lateness != nil {
				delay = *n.Window.Lateness
			}
			return w.FireAt.Add(-delay)
		}
	}
	return w.FireAt
}

func (s *Store) delay(tx *gorm.DB, a *wf.Action) error {
	d := a.Dispatch
	w := wf.Wake{
		WaitView: wf.WaitView{
			ID: s.id(), BindingID: d.BindingID, ObjectType: d.ObjectType, ObjectID: d.ObjectID,
			NodeID: d.NodeID, ActionID: d.ActionID, Kind: "delay", Generation: 1, FireAt: a.Intent.FireTime,
			Status: wf.Register,
		},
		TenantID: d.TenantID, RuleID: d.RuleID, ProductID: d.ProductID, DeviceID: d.DeviceID,
		Source: ruleengine.Source(d.SourceKind), Operation: wf.Register,
	}
	return s.saveWait(tx, w, "", w.FireAt, a.View.CreatedAt)
}

func (s *Store) saveWait(tx *gorm.DB, w wf.Wake, stateID string, due, at time.Time) error {
	raw, err := w.PayloadBytes()
	if err != nil {
		return err
	}
	sum := sha256.Sum256(raw)
	err = one(tx.Exec(`INSERT INTO rule_wait(id,tenant_id,rule_id,binding_id,object_type,object_id,product_id,device_id,
            source,state_id,state_epoch,node_id,action_id,kind,status,generation,logical_due_at,fire_at,fire_id,
            payload,payload_digest,created_at,updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        ON CONFLICT (id) DO UPDATE SET generation=excluded.generation,status=excluded.status,reason='',fire_id=NULL,
            notified_id=NULL,logical_due_at=excluded.logical_due_at,fire_at=excluded.fire_at,
            payload=excluded.payload,payload_digest=excluded.payload_digest,updated_at=excluded.updated_at
        WHERE rule_wait.tenant_id=excluded.tenant_id AND rule_wait.generation<excluded.generation
            AND rule_wait.state_id=excluded.state_id AND rule_wait.state_epoch=excluded.state_epoch`,
		w.ID, w.TenantID, w.RuleID, w.BindingID, w.ObjectType, w.ObjectID, nullID(w.ProductID), nullID(w.DeviceID),
		w.Source,
		nullID(stateID), nullID(w.StateEpoch), w.NodeID, nullID(w.ActionID), w.Kind, w.Status, w.Generation, due,
		w.FireAt, nullID(w.FireID), raw, sum[:], at, at))
	if err != nil {
		return err
	}
	if err := closeTimers(tx, w.TenantID, w.ID, w.Generation, at); err != nil {
		return err
	}
	next := at
	if w.Operation == wf.Activate {
		next = w.FireAt
	}
	return s.enqueueTimer(tx, w.TenantID, w.ID, w.Generation, w.Operation, next)
}

func closeTimers(tx *gorm.DB, tenant, id string, generation int64, at time.Time) error {
	return tx.Exec(`UPDATE rule_timer_intent SET next_attempt_at=NULL,updated_at=?,lease_until=NULL
        WHERE tenant_id=? AND wait_id=? AND generation<=? AND next_attempt_at IS NOT NULL`,
		at, tenant, id, generation).Error
}

func (s *Store) enqueueTimer(tx *gorm.DB, tenant, id string, gen int64, op string, at time.Time) error {
	now := s.now()
	return one(tx.Exec(`INSERT INTO rule_timer_intent(id,tenant_id,wait_id,generation,operation,next_attempt_at,
        created_at,updated_at)
        VALUES (?,?,?,?,?,?,?,?) ON CONFLICT (tenant_id,wait_id,generation,operation)
        DO UPDATE SET next_attempt_at=excluded.next_attempt_at,updated_at=excluded.updated_at,lease_until=NULL,
            lease=rule_timer_intent.lease+1`, s.id(), tenant, id, gen, op, at, now, now))
}

// 在发出取消请求前使本地租约失效。待激活的首报等待尚未向调度器登记。
func (s *Store) cancelWait(tx *gorm.DB, tenant, id string, generation int64, notify bool, at time.Time) error {
	if err := one(tx.Exec(`UPDATE rule_wait SET status='CANCELED',updated_at=?
 WHERE tenant_id=? AND id=? AND generation=?`, at, tenant, id, generation)); err != nil {
		return err
	}
	if err := closeTimers(tx, tenant, id, generation, at); err != nil {
		return err
	}
	if !notify {
		return nil
	}
	return s.enqueueTimer(tx, tenant, id, generation, wf.Cancel, at)
}
