// Package data 提供 scheduler 的 PostgreSQL、NATS 与 Valkey 适配器。
package data

import (
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/scheduler/internal/biz"
)

// timerRow 只读业务所需列。对由取消直接建立的记录，用空 fire_id 表示没有对应的登记。
type timerRow struct {
	ID          uuid.UUID `gorm:"column:id"`
	TenantID    uuid.UUID `gorm:"column:tenant_id"`
	Owner       string    `gorm:"column:owner"`
	Kind        string    `gorm:"column:kind"`
	TimerKey    string    `gorm:"column:timer_key"`
	Shard       int       `gorm:"column:shard"`
	Version     int64     `gorm:"column:version"`
	State       biz.State `gorm:"column:state"`
	FireID      uuid.UUID `gorm:"column:fire_id"`
	FireAt      time.Time `gorm:"column:fire_at"`
	ScheduledAt time.Time `gorm:"column:scheduled_at"`
	Payload     []byte    `gorm:"column:payload"`
	TraceParent string    `gorm:"column:trace_parent"`
	EndedAt     time.Time `gorm:"column:ended_at"`
	UpdatedAt   time.Time `gorm:"column:updated_at"`
}

func timers(rs []timerRow) []*biz.Timer {
	out := make([]*biz.Timer, len(rs))
	for i := range rs {
		r := &rs[i]
		out[i] = &biz.Timer{
			ID: r.ID, TenantID: r.TenantID, Owner: r.Owner,
			Key: biz.Key{Kind: r.Kind, Name: r.TimerKey}, Shard: r.Shard,
			Version: r.Version, State: r.State, FireID: r.FireID, FireAt: r.FireAt.UTC(),
			ScheduledAt: r.ScheduledAt.UTC(),
			Payload:     r.Payload, TraceParent: r.TraceParent, EndedAt: r.EndedAt.UTC(), UpdatedAt: r.UpdatedAt.UTC(),
		}
	}
	return out
}

// writeBatch 让单行标量与多行数组保留相同的空值语义和顺序。
func writeBatch(ts []*biz.Timer) (string, []any) {
	if len(ts) == 1 {
		t := ts[0]
		var id *uuid.UUID
		var fire, scheduled, ended *time.Time
		if t.FireID != uuid.Nil {
			id, fire, scheduled = &t.FireID, &t.FireAt, &t.ScheduledAt
		}
		if !t.EndedAt.IsZero() {
			ended = &t.EndedAt
		}
		payload := t.Payload
		if payload == nil {
			payload = []byte{}
		}
		return writeOneSQL, []any{
			t.ID, t.TenantID, t.Owner, t.Key.Kind, t.Key.Name, t.Shard, t.Version, string(t.State),
			id, fire, scheduled, payload, t.TraceParent, ended, t.UpdatedAt,
		}
	}
	n := len(ts)
	ids := make([]uuid.UUID, n)
	kinds, names := make([]string, n), make([]string, n)
	shards := make([]int, n)
	versions := make([]int64, n)
	states := make([]string, n)
	fireIDs := make([]*uuid.UUID, n)
	fireTimes, scheduled := make([]*time.Time, n), make([]*time.Time, n)
	payloads := make([][]byte, n)
	traces := make([]string, n)
	ends := make([]*time.Time, n)
	updated := make([]time.Time, n)
	for i, t := range ts {
		ids[i], kinds[i], names[i], shards[i] = t.ID, t.Key.Kind, t.Key.Name, t.Shard
		versions[i], states[i] = t.Version, string(t.State)
		if t.FireID != uuid.Nil {
			fireIDs[i], fireTimes[i], scheduled[i] = &t.FireID, &t.FireAt, &t.ScheduledAt
		}
		traces[i], payloads[i], updated[i] = t.TraceParent, t.Payload, t.UpdatedAt
		if !t.EndedAt.IsZero() {
			ends[i] = &t.EndedAt
		}
	}
	return writeRowsSQL, []any{
		ts[0].TenantID, ts[0].Owner, db.Array(ids), db.Array(kinds), db.Array(names), db.Array(shards),
		db.Array(versions), db.Array(states),
		db.Array(fireIDs), db.Array(fireTimes), db.Array(scheduled), db.Array(payloads), db.Array(traces),
		db.Array(ends), db.Array(updated),
	}
}
