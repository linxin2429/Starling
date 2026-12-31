package workflow

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

// Sources 以 PG 处置前缀和代理保留边界核对每个物理来源，不借用租户的业务事务。
type Sources struct {
	Store      *Store
	Bus        *mq.Conn
	Partitions int
	// Epoch 是当前来源代，没有启用遥测日志时也用它判断旧登记是否已经作废。没有配置时为零值。
	Epoch uuid.UUID
	// Telemetry 为空表示本副本没有启用遥测日志。
	Telemetry *TelemetryLog
}

var _ wf.Coverage = (*Sources)(nil)

const (
	progressColumns = `stream_since,consumer_since,checked_at,first_seq,tail_seq,ack_floor,pending,
 unacked,redelivered,stalled_since,completed,sparse,gap_first,gap_last,gap_start,gap_end,gap_reason`
	progressQuery = "SELECT " + progressColumns +
		" FROM rule_source_progress WHERE tenant_id=? AND stream_name=? AND durable=?"
)

// update 锁定并更新一条来源进度。mutate 可以在同一事务中核对其他条件。
func (s *Sources) update(
	ctx context.Context, stream, durable string, initial *sourceRow, mutate func(*gorm.DB, *sourceRow) error,
) error {
	var sealed bool
	err := s.transaction(ctx, func(tx *gorm.DB) error {
		at := s.Store.now()
		if initial != nil {
			if err := s.admit(tx, stream, durable, initial, at); err != nil {
				return err
			}
		}
		var row sourceRow
		found := tx.Raw(progressQuery+" FOR UPDATE", audit.PlatformTenantID, stream, durable).Scan(&row)
		if err := one(found); err != nil {
			return err
		}
		if row.sealed() {
			return errSealed()
		}
		if err := mutate(tx, &row); err != nil {
			return err
		}
		sealed = row.sealed()
		return s.save(tx, stream, durable, &row, at)
	})
	if err == nil && sealed {
		return errSealed()
	}
	return err
}

func errSealed() error {
	return unavailable("来源流已经重建或存在无法定位的丢失，须先核验原始进度")
}

// transaction 使用平台保留租户，来源进度不属于任何业务租户。
func (s *Sources) transaction(ctx context.Context, fn func(tx *gorm.DB) error, opts ...db.TxOption) error {
	st := s.Store
	return st.DB.InTx(db.WithTenant(ctx, audit.PlatformTenantID), func(inner context.Context) error {
		return fn(st.DB.Conn(inner))
	}, opts...)
}

func (*Sources) save(tx *gorm.DB, stream, durable string, row *sourceRow, at time.Time) error {
	return one(tx.Exec(`UPDATE rule_source_progress SET stream_since=?,
             consumer_since=?,checked_at=?,first_seq=?,tail_seq=?,ack_floor=?,pending=?,unacked=?,redelivered=?,
             stalled_since=?,completed=?,sparse=?::jsonb,gap_first=?,gap_last=?,gap_start=?,gap_end=?,gap_reason=?,
             updated_at=?,updated_by='system:rule' WHERE tenant_id=? AND stream_name=? AND durable=?`,
		row.StreamSince, nullTime(row.ConsumerSince), row.CheckedAt, row.FirstSeq, row.TailSeq, row.AckFloor,
		row.Pending, row.Unacked, row.Redelivered, nullTime(row.StalledSince), row.Completed, string(row.Sparse),
		row.GapFirst, row.GapLast, nullTime(row.GapStart), nullTime(row.GapEnd), row.GapReason,
		at, audit.PlatformTenantID, stream, durable))
}

// admit 首次登记一条来源，已登记时没有副作用。
func (s *Sources) admit(tx *gorm.DB, stream, durable string, initial *sourceRow, at time.Time) error {
	return tx.Exec(`INSERT INTO rule_source_progress
             (id,tenant_id,stream_name,durable,stream_since,checked_at,first_seq,tail_seq,ack_floor,pending,
              unacked,redelivered,completed,sparse,gap_first,gap_last,gap_reason,
              created_at,updated_at,created_by,updated_by)
             VALUES (?,?,?,?,?,?,0,0,0,0,0,0,0,'[]',0,0,'',?,?,'system:rule','system:rule')
             ON CONFLICT (tenant_id,stream_name,durable) DO NOTHING`,
		s.Store.id(), audit.PlatformTenantID, stream, durable, initial.StreamSince, initial.CheckedAt, at, at).Error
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
	return s.update(ctx, stream, durable, &seen, func(_ *gorm.DB, row *sourceRow) error {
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
	return s.update(ctx, stream, durable, nil, func(_ *gorm.DB, row *sourceRow) error {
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
// 属性与事件窗口同时核对 EVENTS 和遥测日志：任一来源有缺口就冻结，到期结算须等两个来源都达到各自的截点。
func (s *Sources) VerifyWindow(ctx context.Context, q wf.SourceWindow) (wf.SourceCheck, error) {
	id, err := idgen.Parse(q.DeviceID)
	if err != nil || q.ValidFrom.IsZero() {
		return wf.SourceCheck{}, corrupt()
	}
	p := mq.Partition(id, s.Partitions)
	events, frames := mq.PartitionStreamName(mq.StreamEvents, p), mq.PartitionStreamName(mq.StreamTelemetry, p)
	if q.Source == ruleengine.Status {
		frames = ""
	}
	target, err := s.cut(ctx, events, frames, q)
	if err != nil {
		return wf.SourceCheck{}, err
	}
	var fixed wf.LogCut
	if q.Wake != nil && frames != "" && s.Telemetry.active() {
		if fixed, err = s.Telemetry.cut(ctx, p, q.Wake); err != nil {
			return wf.SourceCheck{}, err
		}
	}
	rows, err := s.snapshot(ctx, p, events, frames)
	if err != nil {
		return wf.SourceCheck{}, err
	}
	row, ok := rows[events]
	if !ok {
		return wf.SourceCheck{}, wf.Conflict()
	}
	if err := s.current(&row.Progress); err != nil {
		return wf.SourceCheck{}, err
	}
	check := row.Progress.check(q.ValidFrom, target)
	check.Log = fixed
	if log, registered := rows[frames]; registered {
		if err := s.include(&check, log, q); err != nil {
			return wf.SourceCheck{}, err
		}
	}
	return check, nil
}

// snapshot 在一条语句中读取两个来源的缺口与完成位置。位置和缺口分两次读时，读者可能恰好在中间登记缺口并推进位置。
// 读者位置只在登记的流与当前进度相同时有效，旧来源代的副本不能拿旧位置去证明新流已经处理完。
func (s *Sources) snapshot(ctx context.Context, p int, streams ...string) (map[string]*windowRow, error) {
	var rows []*windowRow
	err := s.transaction(ctx, func(tx *gorm.DB) error {
		return tx.Raw(`SELECT p.stream_name,p.checked_at,p.completed,p.gap_end,p.gap_reason,
 (SELECT r.done_seq FROM telemetry_reader r WHERE r.source_epoch=? AND r.reader=p.durable AND r.log_partition=?
  AND r.stream_since=p.stream_since) AS settled
 FROM rule_source_progress p WHERE p.tenant_id=? AND p.stream_name IN ? AND p.durable=?`,
			s.Epoch, p, audit.PlatformTenantID, streams, deviceSource).Scan(&rows).Error
	}, db.ReadOnly())
	if err != nil {
		return nil, err
	}
	out := make(map[string]*windowRow, len(rows))
	for _, row := range rows {
		out[row.StreamName] = row
	}
	return out, nil
}

// current 拒绝已封存或长时间没有核对的来源。
func (s *Sources) current(row *sourceRow) error {
	if row.sealed() {
		return errSealed()
	}
	if s.Store.now().Sub(row.CheckedAt) > 2*time.Minute {
		return unavailable("缺少近期规则来源巡检")
	}
	return nil
}

func (s *Sources) cut(ctx context.Context, stream, frames string, q wf.SourceWindow) (uint64, error) {
	if q.Wake == nil {
		if q.Input.First == 0 || q.Input.First > q.Input.Sequence {
			return 0, corrupt()
		}
		switch q.Input.Stream {
		case stream:
			return q.Input.First - 1, nil
		case frames:
			// 读者按次序处理同设备的记录，前序没有结论时后续记录留在队列中，不会进入求值，因此前序已由调用方保证。
			// 与 EVENTS 之间的先后差异由窗口允许的乱序时长吸收。
			return 0, nil
		default:
			return 0, corrupt()
		}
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
	err = s.update(ctx, stream, deviceSource, &seen, func(_ *gorm.DB, row *sourceRow) error {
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
          source_cut=COALESCE(source_cut,NULLIF(?::bigint,0)),
          source_raw_cut=COALESCE(source_raw_cut,?::bigint),source_log_cut=COALESCE(source_log_cut,?::bigint),
          updated_at=? WHERE tenant_id=? AND id=? AND wait_id=? AND operation='SETTLE'
          AND generation=? AND lease=? AND lease_until>?`,
			next, check.Target, check.Log.Raw, check.Log.Frame, at,
			w.TenantID, w.IntentID, w.ID, w.Generation, w.Lease, at))
	})
}
