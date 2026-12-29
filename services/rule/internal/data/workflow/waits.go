package workflow

import (
	"context"
	"crypto/sha256"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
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

type pendingWait struct {
	ID                  uuid.UUID
	DeviceID, ProductID string
	Generation          int64
	Status              string
}

func (s *Store) cancelBinding(tx *gorm.DB, b wf.Binding, at time.Time) error {
	const page = 500
	after := uuid.Nil
	for {
		var rows []pendingWait
		// 提前提交的版本切换不能吞掉生效前到期的等待。迟到时由实际结算点的状态段裁决。
		q := tx.Raw(`SELECT id,generation,status,device_id,product_id FROM rule_wait
        WHERE tenant_id=? AND binding_id=? AND kind='wait' AND id>?
        AND (? OR fire_at>=?)
        AND (?::uuid IS NULL OR device_id=?) AND (?::uuid IS NULL OR state_epoch=?)
        AND status NOT IN ('SETTLED','CANCELED','BLOCKED') ORDER BY id LIMIT ? FOR UPDATE`,
			b.TenantID, b.BindingID, after, b.KeepWait == nil, at, nullID(b.DeviceID), nullID(b.DeviceID),
			nullID(b.StateEpoch), nullID(b.StateEpoch), page).Scan(&rows)
		if q.Error != nil {
			return q.Error
		}
		if err := s.cancelWaits(tx, b, rows, at); err != nil {
			return err
		}
		if len(rows) < page {
			return nil
		}
		after = rows[len(rows)-1].ID
	}
}

// 先让本地租约失效，再给已登记的等待批量追加取消意图。首次激活尚未交给调度器。
func (s *Store) cancelWaits(tx *gorm.DB, b wf.Binding, rows []pendingWait, at time.Time) error {
	var ids, intents, notify []uuid.UUID
	var generations []int64
	for _, row := range rows {
		if b.KeepWait != nil && b.KeepWait(row.DeviceID, row.ProductID) {
			continue
		}
		ids = append(ids, row.ID)
		generations = append(generations, row.Generation)
		if row.Status != wf.Activate {
			intents = append(intents, s.IDs.New())
			notify = append(notify, row.ID)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	q := tx.Exec(`UPDATE rule_wait w SET status='CANCELED',updated_at=?
        FROM unnest(?::uuid[],?::bigint[]) AS c(id,generation)
        WHERE w.tenant_id=? AND w.id=c.id AND w.generation=c.generation`,
		at, db.Array(ids), db.Array(generations), b.TenantID)
	if q.Error != nil {
		return q.Error
	}
	if q.RowsAffected != int64(len(ids)) {
		return wf.Conflict()
	}
	q = tx.Exec(`UPDATE rule_timer_intent i SET next_attempt_at=NULL,updated_at=?,lease_until=NULL
        FROM unnest(?::uuid[],?::bigint[]) AS c(id,generation)
        WHERE i.tenant_id=? AND i.wait_id=c.id AND i.generation<=c.generation AND i.next_attempt_at IS NOT NULL`,
		at, db.Array(ids), db.Array(generations), b.TenantID)
	if q.Error != nil || len(notify) == 0 {
		return q.Error
	}
	now := s.now()
	q = tx.Exec(`INSERT INTO rule_timer_intent(id,tenant_id,wait_id,generation,operation,next_attempt_at,
        created_at,updated_at)
        SELECT c.id,w.tenant_id,w.id,w.generation,'CANCEL',?,?,?
        FROM unnest(?::uuid[],?::uuid[]) AS c(id,wait_id)
        JOIN rule_wait w ON w.tenant_id=? AND w.id=c.wait_id
        ON CONFLICT (tenant_id,wait_id,generation,operation)
        DO UPDATE SET next_attempt_at=excluded.next_attempt_at,updated_at=excluded.updated_at,
            lease_until=NULL,lease=rule_timer_intent.lease+1`,
		at, now, now, db.Array(intents), db.Array(notify), b.TenantID)
	if q.Error != nil {
		return q.Error
	}
	if q.RowsAffected != int64(len(notify)) {
		return wf.Conflict()
	}
	return nil
}

func (s *Store) setWait(tx *gorm.DB, d *wf.Decision, at time.Time) error {
	timer := d.After.Timer
	k := d.After.Next.Key
	id := d.Before.WaitID
	if timer.Cancel {
		wait, err := idgen.Parse(id)
		if err != nil {
			return err
		}
		rows := []pendingWait{{ID: wait, Generation: timer.Generation}}
		return s.cancelWaits(tx, wf.Binding{TenantID: k.TenantID}, rows, at)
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
