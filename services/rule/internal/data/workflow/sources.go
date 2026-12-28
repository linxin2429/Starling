package workflow

import (
	"context"
	"errors"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// Sources 以 PG 处置前缀和代理保留边界核对每个物理来源，不借用租户的业务事务。
type Sources struct {
	Store      *Store
	Bus        *mq.Conn
	Partitions int
}

var _ wf.Coverage = (*Sources)(nil)

const progressQuery = `SELECT stream_since,consumer_since,checked_at,first_seq,tail_seq,ack_floor,pending,
 unacked,redelivered,stalled_since,completed,sparse,gap_first,gap_last,gap_start,gap_end,gap_reason
 FROM rule_source_progress WHERE tenant_id=? AND stream_name=? AND durable=?`

func (s *Sources) update(
	ctx context.Context, stream, durable string, initial *sourceRow, mutate func(*sourceRow) error,
) error {
	tenant := audit.PlatformTenantID
	st := s.Store
	var sealed bool
	err := st.DB.InTx(db.WithTenant(ctx, tenant), func(inner context.Context) error {
		tx := st.DB.Conn(inner)
		at := st.now()
		if initial != nil {
			q := tx.Exec(`INSERT INTO rule_source_progress
             (id,tenant_id,stream_name,durable,stream_since,checked_at,first_seq,tail_seq,ack_floor,pending,
              unacked,redelivered,completed,sparse,gap_first,gap_last,gap_reason,
              created_at,updated_at,created_by,updated_by)
             VALUES (?,?,?,?,?,?,0,0,0,0,0,0,0,'[]',0,0,'',?,?,'system:rule','system:rule')
             ON CONFLICT (tenant_id,stream_name,durable) DO NOTHING`,
				st.id(), tenant, stream, durable, initial.StreamSince, initial.CheckedAt, at, at)
			if q.Error != nil {
				return q.Error
			}
		}
		var row sourceRow
		if err := one(tx.Raw(progressQuery+" FOR UPDATE", tenant, stream, durable).Scan(&row)); err != nil {
			return err
		}
		if row.sealed() {
			return unavailable("来源流已经重建或存在无法定位的丢失，须先核验原始进度")
		}
		if err := mutate(&row); err != nil {
			return err
		}
		sealed = row.sealed()
		return one(tx.Exec(`UPDATE rule_source_progress SET
             consumer_since=?,checked_at=?,first_seq=?,tail_seq=?,ack_floor=?,pending=?,unacked=?,redelivered=?,
             stalled_since=?,completed=?,sparse=?::jsonb,gap_first=?,gap_last=?,gap_start=?,gap_end=?,gap_reason=?,
             updated_at=?,updated_by='system:rule' WHERE tenant_id=? AND stream_name=? AND durable=?`,
			nullTime(row.ConsumerSince), row.CheckedAt, row.FirstSeq, row.TailSeq, row.AckFloor, row.Pending,
			row.Unacked, row.Redelivered, nullTime(row.StalledSince), row.Completed, string(row.Sparse),
			row.GapFirst, row.GapLast, nullTime(row.GapStart), nullTime(row.GapEnd), row.GapReason,
			at, tenant, stream, durable))
	})
	if err == nil && sealed {
		return unavailable("来源流已经重建或存在无法定位的丢失，须先核验原始进度")
	}
	return err
}

func (s *Sources) sample(ctx context.Context, stream, durable string) (sourceRow, error) {
	js := s.Bus.JetStream()
	info, err := js.Consumer(ctx, stream, durable)
	var row sourceRow
	switch {
	case err == nil:
		ci := info.CachedInfo()
		row.ConsumerSince = ci.Created.UTC().Truncate(time.Microsecond)
		row.AckFloor = ci.AckFloor.Stream
		row.Pending, row.Unacked, row.Redelivered = ci.NumPending, ci.NumAckPending, ci.NumRedelivered
	case !errors.Is(err, jetstream.ErrConsumerNotFound):
		return row, err
	}
	origin, err := js.Stream(ctx, stream)
	if err != nil {
		return row, err
	}
	si := origin.CachedInfo()
	row.StreamSince = si.Created.UTC().Truncate(time.Microsecond)
	row.FirstSeq, row.TailSeq = si.State.FirstSeq, si.State.LastSeq
	// Interest 保留策略会正常删除已确认项。只有代理明确声明的 Lost 才可作为物理丢失证据。
	if lost := si.State.Lost; lost != nil {
		row.lost = lost.Msgs
		row.unlocated = len(lost.Msgs) == 0
	}
	row.CheckedAt = s.Store.now()
	return row, nil
}

// InspectSource 在启动、收到缺口提示和周期巡检时核对实际保留范围。不能把重建消费者视为历史恢复。
func (s *Sources) InspectSource(ctx context.Context, stream, durable string) error {
	seen, err := s.sample(ctx, stream, durable)
	if err != nil {
		return err
	}
	return s.update(ctx, stream, durable, &seen, func(row *sourceRow) error {
		if err := row.inspect(seen, durable); err != nil {
			return err
		}
		if !row.StalledSince.IsZero() && row.CheckedAt.Sub(row.StalledSince) >= time.Minute {
			s.Store.Metrics.Blocked(ctx, "SOURCE_STALLED")
		}
		if !row.GapEnd.IsZero() {
			s.Store.Metrics.Blocked(ctx, "SOURCE_GAP")
		}
		return nil
	})
}

// RecordSource 将处置位置和缺口在同一事务中登记。即使在业务提交与登记之间中断也只能重投原消息。
func (s *Sources) RecordSource(ctx context.Context, stream, durable string, records []wf.SourceReceipt) error {
	return s.update(ctx, stream, durable, nil, func(row *sourceRow) error {
		now := s.Store.now()
		if durable == deviceSource {
			return row.advance(records, now)
		}
		for _, r := range records {
			if r.Lost {
				row.lose(r.Sequence, r.Sequence, now, "DEAD_LETTER")
			}
		}
		return nil
	})
}

// VerifyWindow 从首次结算核对固定流尾。普通观测只依赖当前批前的已提交位置，不要求实时流排空。
func (s *Sources) VerifyWindow(ctx context.Context, q wf.SourceWindow) (wf.SourceCheck, error) {
	id, err := idgen.Parse(q.DeviceID)
	if err != nil || q.ValidFrom.IsZero() {
		return wf.SourceCheck{}, corrupt()
	}
	stream := mq.PartitionStreamName(mq.StreamEvents, mq.Partition(id, s.Partitions))
	target, err := s.cut(ctx, stream, q)
	if err != nil {
		return wf.SourceCheck{}, err
	}
	var row sourceRow
	err = s.Store.DB.InTx(db.WithTenant(ctx, audit.PlatformTenantID), func(inner context.Context) error {
		return one(s.Store.DB.Conn(inner).Raw(progressQuery, audit.PlatformTenantID, stream, deviceSource).Scan(&row))
	}, db.ReadOnly())
	if err != nil {
		return wf.SourceCheck{}, err
	}
	if row.sealed() {
		return wf.SourceCheck{}, unavailable("来源流已经重建或存在无法定位的丢失，须先核验原始进度")
	}
	if s.Store.now().Sub(row.CheckedAt) > 2*time.Minute {
		return wf.SourceCheck{}, unavailable("缺少近期规则来源巡检")
	}
	return row.check(q.ValidFrom, target), nil
}

func (s *Sources) cut(ctx context.Context, stream string, q wf.SourceWindow) (uint64, error) {
	if q.Wake == nil {
		if q.Input.Stream != stream || q.Input.First == 0 || q.Input.First > q.Input.Sequence {
			return 0, corrupt()
		}
		return q.Input.First - 1, nil
	}
	if q.Wake.SourceCut > 0 {
		return q.Wake.SourceCut, nil
	}
	seen, err := s.sample(ctx, stream, deviceSource)
	if err != nil {
		return 0, err
	}
	if seen.ConsumerSince.IsZero() {
		return 0, unavailable("设备事件消费组缺失")
	}
	err = s.update(ctx, stream, deviceSource, &seen, func(row *sourceRow) error {
		return row.inspect(seen, deviceSource)
	})
	return seen.TailSeq, err
}

// RetryWindow 归还同一结算意图并保留原 fire_id、到期时间和来源截点，不新增调度器代次。
func (s *Sources) RetryWindow(ctx context.Context, w wf.Wake, check wf.SourceCheck) error {
	at := s.Store.now()
	reason, next := "SOURCE_BACKLOG", at.Add(time.Second)
	if check.Lost {
		reason, next = "SOURCE_GAP", at.Add(time.Minute)
	}
	return s.Store.transaction(ctx, w.TenantID, func(_ context.Context, tx *gorm.DB) error {
		if err := one(tx.Exec(`UPDATE rule_wait SET reason=?,updated_at=?
          WHERE tenant_id=? AND id=? AND generation=? AND status='SETTLE' AND fire_id=?`,
			reason, at, w.TenantID, w.ID, w.Generation, w.FireID)); err != nil {
			return err
		}
		return one(tx.Exec(`UPDATE rule_timer_intent SET next_attempt_at=?,lease_until=NULL,
          source_cut=COALESCE(source_cut,NULLIF(?::bigint,0)),updated_at=?
          WHERE tenant_id=? AND id=? AND wait_id=? AND operation='SETTLE'
          AND generation=? AND lease=? AND lease_until>?`,
			next, check.Target, at, w.TenantID, w.IntentID, w.ID, w.Generation, w.Lease, at))
	})
}
