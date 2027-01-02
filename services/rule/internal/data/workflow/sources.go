package workflow

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	"github.com/linxin2429/Starling/services/rule/internal/observe"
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

	mu sync.Mutex
	// origins 是本副本首次核对时各来源现有流的创建时间，由 mu 保护。之后看到的流不同时改为零值，不再接受登记：
	// 流被重建，或连到了另一套 NATS，内存中的投递分不清来自哪一条流。
	origins map[sourceKey]time.Time
}

var _ wf.Coverage = (*Sources)(nil)

const (
	progressColumns = `stream_since,consumer_since,checked_at,first_seq,tail_seq,ack_floor,pending,
 unacked,redelivered,stalled_since,completed,sparse,gap_first,gap_last,gap_start,gap_end,gap_reason,
 partition_gap_end,scoped_at,updated_at`
	progressQuery = "SELECT " + progressColumns +
		" FROM rule_source_progress WHERE tenant_id=? AND stream_name=? AND durable=?"
)

type sourceKey struct{ stream, durable string }

// origin 返回本副本首次核对时流的创建时间，还没有核对或已经发现流不同时为零值。
func (s *Sources) origin(stream, durable string) time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.origins[sourceKey{stream, durable}]
}

// pin 记下首次核对时流的创建时间，返回现在看到的是否仍是这条流。
func (s *Sources) pin(stream, durable string, since time.Time) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.origins == nil {
		s.origins = make(map[sourceKey]time.Time)
	}
	key := sourceKey{stream, durable}
	origin, ok := s.origins[key]
	if !ok {
		s.origins[key] = since
		return true
	}
	if !origin.Equal(since) {
		s.origins[key] = time.Time{}
		return false
	}
	return true
}

// update 锁定并更新一条来源进度。mutate 可以在同一事务中核对其他条件。
func (s *Sources) update(
	ctx context.Context, stream, durable string, initial *sourceRow, mutate func(*gorm.DB, *sourceRow) error,
) error {
	var row sourceRow
	var sealed bool // 读到的登记已经封存，本次没有写入
	err := s.transaction(ctx, func(tx *gorm.DB) error {
		at := s.Store.now()
		if initial != nil {
			if err := s.admit(tx, stream, durable, initial, at); err != nil {
				return err
			}
		}
		row, sealed = sourceRow{}, false
		found := tx.Raw(progressQuery+" FOR UPDATE", audit.PlatformTenantID, stream, durable).Scan(&row)
		if err := one(found); err != nil {
			return err
		}
		if sealed = row.sealed(); sealed {
			return errSealed()
		}
		row.PartitionGapEnd = row.resolve()
		if err := mutate(tx, &row); err != nil {
			return err
		}
		return s.save(tx, stream, durable, &row, at)
	})
	if err != nil {
		if sealed {
			s.Store.Metrics.SourceSealed(stream, durable, true)
		}
		return err
	}
	s.report(ctx, durable, &row)
	s.Store.Metrics.SourceSealed(stream, durable, row.sealed())
	if row.sealed() {
		return errSealed()
	}
	return nil
}

func errSealed() error {
	return errorx.Unavailable(errorx.ReasonUnavailable, "来源流已经重建或存在无法定位的丢失，须先核验原始进度").
		WithCause(wf.ErrSourceSealed)
}

// transaction 使用平台保留租户，来源进度不属于任何业务租户。
func (s *Sources) transaction(ctx context.Context, fn func(tx *gorm.DB) error, opts ...db.TxOption) error {
	st := s.Store
	return st.DB.InTx(db.WithTenant(ctx, audit.PlatformTenantID), func(inner context.Context) error {
		return fn(st.DB.Conn(inner))
	}, opts...)
}

// report 在提交后统计影响整个来源的新缺口。
func (s *Sources) report(ctx context.Context, durable string, rows ...*sourceRow) {
	scope := observe.GapPartition
	if durable != deviceSource {
		scope = observe.GapStream
	}
	for _, row := range rows {
		for _, reason := range row.wide {
			s.Store.Metrics.SourceGap(ctx, scope, reason, 1)
		}
	}
}

func (*Sources) save(tx *gorm.DB, stream, durable string, row *sourceRow, at time.Time) error {
	return one(tx.Exec(`UPDATE rule_source_progress SET stream_since=?,
             consumer_since=?,checked_at=?,first_seq=?,tail_seq=?,ack_floor=?,pending=?,unacked=?,redelivered=?,
             stalled_since=?,completed=?,sparse=?::jsonb,gap_first=?,gap_last=?,gap_start=?,gap_end=?,gap_reason=?,
             partition_gap_end=?,scoped_at=?,updated_at=?,updated_by='system:rule'
             WHERE tenant_id=? AND stream_name=? AND durable=?`,
		row.StreamSince, nullTime(row.ConsumerSince), row.CheckedAt, row.FirstSeq, row.TailSeq, row.AckFloor,
		row.Pending, row.Unacked, row.Redelivered, nullTime(row.StalledSince), row.Completed, string(row.Sparse),
		row.GapFirst, row.GapLast, nullTime(row.GapStart), nullTime(row.GapEnd), row.GapReason,
		nullTime(row.PartitionGapEnd), at, at, audit.PlatformTenantID, stream, durable))
}

// admit 首次登记一条来源，已登记时没有副作用。
func (s *Sources) admit(tx *gorm.DB, stream, durable string, initial *sourceRow, at time.Time) error {
	return tx.Exec(`INSERT INTO rule_source_progress
             (id,tenant_id,stream_name,durable,stream_since,checked_at,first_seq,tail_seq,ack_floor,pending,
              unacked,redelivered,completed,sparse,gap_first,gap_last,gap_reason,
              scoped_at,created_at,updated_at,created_by,updated_by)
             VALUES (?,?,?,?,?,?,0,0,0,0,0,0,0,'[]',0,0,'',?,?,?,'system:rule','system:rule')
             ON CONFLICT (tenant_id,stream_name,durable) DO NOTHING`,
		s.Store.id(), audit.PlatformTenantID, stream, durable, initial.StreamSince, initial.CheckedAt, at, at, at).Error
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
// 现有流与首次核对时不同时照常封存，再返回 ErrSourceRenewed，封存写不进去也一样。
func (s *Sources) InspectSource(ctx context.Context, stream, durable string) error {
	seen, err := s.sample(ctx, stream, durable)
	if err != nil {
		return err
	}
	same := s.pin(stream, durable, seen.StreamSince)
	err = s.update(ctx, stream, durable, &seen, func(_ *gorm.DB, row *sourceRow) error {
		if err := row.inspect(seen, durable); err != nil {
			return err
		}
		if !row.StalledSince.IsZero() && row.CheckedAt.Sub(row.StalledSince) >= time.Minute {
			s.Store.Metrics.Blocked(ctx, observe.SourceStalled)
		}
		return nil
	})
	if same {
		return err
	}
	if err != nil {
		return fmt.Errorf("%w: %w", wf.ErrSourceRenewed, err)
	}
	return wf.ErrSourceRenewed
}

// RecordSource 登记处置位置和缺口。认得出设备的缺口先按设备提交，再推进位置，中途退出时原消息重投，再登记一次。
// 反过来写时，窗口可能看到位置已经越过这条上报，却看不到缺口，把丢失当成没有上报。
func (s *Sources) RecordSource(ctx context.Context, stream, durable string, records []wf.SourceReceipt) error {
	origin := s.origin(stream, durable)
	if origin.IsZero() {
		return unavailable("来源还没有核对，或现有流已经不同，不能登记处置位置")
	}
	if durable == deviceSource {
		if err := s.loseLocated(ctx, stream, records); err != nil {
			return err
		}
	}
	return s.update(ctx, stream, durable, nil, func(_ *gorm.DB, row *sourceRow) error {
		if !row.StreamSince.Equal(origin) {
			return wf.ErrSourceRenewed
		}
		now := s.Store.now()
		if durable == deviceSource {
			return row.advance(records, now)
		}
		for _, r := range records {
			if r.Lost {
				row.lose(r.Sequence, r.Sequence, now, observe.GapDeadLetter, false)
			}
		}
		return nil
	})
}

// loseLocated 登记认得出设备的丢失。位置已有处置记录时登记过，不再推后界限：死信写不进去时，消息会反复处理并再次失败。
func (s *Sources) loseLocated(ctx context.Context, stream string, records []wf.SourceReceipt) error {
	lost := slices.DeleteFunc(slices.Clone(records), func(r wf.SourceReceipt) bool {
		return !r.Lost || r.Owner.DeviceID == ""
	})
	if len(lost) == 0 {
		return nil
	}
	var row sourceRow
	err := s.transaction(ctx, func(tx *gorm.DB) error {
		return one(tx.Raw(progressQuery, audit.PlatformTenantID, stream, deviceSource).Scan(&row))
	}, db.ReadOnly())
	if err != nil {
		return err
	}
	ahead, err := row.ahead()
	if err != nil {
		return err
	}
	owners := make([]wf.SourceOwner, 0, len(lost))
	for _, r := range lost {
		if !row.disposed(ahead, r.Sequence) {
			owners = append(owners, r.Owner)
		}
	}
	return s.loseDevices(ctx, owners, observe.GapDeadLetter)
}

// loseDevices 登记设备的缺口界限，只取较大值。同一租户合并为一条语句，按设备排序加锁。
func (s *Sources) loseDevices(ctx context.Context, owners []wf.SourceOwner, reason observe.GapReason) error {
	tenants := make(map[string][]string)
	for _, o := range owners {
		if !slices.Contains(tenants[o.TenantID], o.DeviceID) {
			tenants[o.TenantID] = append(tenants[o.TenantID], o.DeviceID)
		}
	}
	at := s.Store.now()
	for _, tenant := range slices.Sorted(maps.Keys(tenants)) {
		devices := tenants[tenant]
		slices.Sort(devices)
		ids := make([]string, len(devices))
		for i := range ids {
			ids[i] = s.Store.id()
		}
		err := s.Store.transaction(ctx, tenant, func(_ context.Context, tx *gorm.DB) error {
			return tx.Exec(`INSERT INTO rule_device_gap
                 (id,tenant_id,device_id,gap_end,reason,created_at,updated_at,created_by,updated_by)
                 SELECT c.id,?,c.device_id,?,?,?,?,'system:rule','system:rule'
                 FROM unnest(?::uuid[],?::uuid[]) AS c(id,device_id) ORDER BY c.device_id
                 ON CONFLICT (tenant_id,device_id) DO UPDATE SET gap_end=excluded.gap_end,reason=excluded.reason,
                 updated_at=excluded.updated_at,updated_by=excluded.updated_by
                 WHERE rule_device_gap.gap_end<excluded.gap_end`,
				tenant, at.Add(clockMargin), reason.String(), at, at, db.Array(ids), db.Array(devices)).Error
		})
		if err != nil {
			return err
		}
		s.Store.Metrics.SourceGap(ctx, observe.GapDevice, reason, len(devices))
	}
	return nil
}

// VerifyWindow 从首次结算核对固定流尾。普通观测只依赖当前批前的已提交位置，不要求实时流排空。
// 属性与事件窗口同时核对 EVENTS 和遥测日志，界限取两者中较晚的，到期结算须等两个来源都达到各自的截点。
func (s *Sources) VerifyWindow(ctx context.Context, q wf.SourceWindow) (wf.SourceCheck, error) {
	id, err := idgen.Parse(q.DeviceID)
	if err != nil {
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
	check := row.Progress.check(target)
	check.Log = fixed
	if log, registered := rows[frames]; registered {
		if err := s.include(&check, log, q); err != nil {
			return wf.SourceCheck{}, err
		}
	}
	return check, nil
}

// snapshot 在一条语句中读取两个来源的界限与完成位置。分两次读时，读者可能恰好在中间登记缺口并推进位置。
// 读者位置只在登记的流与当前进度相同时有效，旧来源代的副本不能拿旧位置去证明新流已经处理完。
func (s *Sources) snapshot(ctx context.Context, p int, streams ...string) (map[string]*windowRow, error) {
	var rows []*windowRow
	err := s.transaction(ctx, func(tx *gorm.DB) error {
		return tx.Raw(`SELECT p.stream_name,p.checked_at,p.completed,p.gap_end,p.gap_reason,p.partition_gap_end,
 p.scoped_at,p.updated_at,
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
	// 结算比巡检频繁，可能先看到流不同并写入封存。这时也不再接受登记，由下一次巡检退出。
	s.pin(stream, deviceSource, seen.StreamSince)
	if seen.ConsumerSince.IsZero() {
		return 0, unavailable("设备事件消费组缺失")
	}
	err = s.update(ctx, stream, deviceSource, &seen, func(_ *gorm.DB, row *sourceRow) error {
		return row.inspect(seen, deviceSource)
	})
	return seen.TailSeq, err
}

// RetryWindow 归还同一结算意图并保留原 fire_id、到期时间和来源截点，不新增调度器代次。
func (s *Sources) RetryWindow(ctx context.Context, w wf.Wake, check wf.SourceCheck, delay time.Duration) error {
	at := s.Store.now()
	return s.Store.transaction(ctx, w.TenantID, func(_ context.Context, tx *gorm.DB) error {
		if err := one(tx.Exec(`UPDATE rule_wait SET reason='SOURCE_BACKLOG',updated_at=?
          WHERE tenant_id=? AND id=? AND generation=? AND status='SETTLE' AND fire_id=?`,
			at, w.TenantID, w.ID, w.Generation, w.FireID)); err != nil {
			return err
		}
		return one(tx.Exec(`UPDATE rule_timer_intent SET next_attempt_at=?,lease_until=NULL,
          source_cut=COALESCE(source_cut,NULLIF(?::bigint,0)),
          source_raw_cut=COALESCE(source_raw_cut,?::bigint),source_log_cut=COALESCE(source_log_cut,?::bigint),
          updated_at=? WHERE tenant_id=? AND id=? AND wait_id=? AND operation='SETTLE'
          AND generation=? AND lease=? AND lease_until>?`,
			at.Add(delay), check.Target, check.Log.Raw, check.Log.Frame, at,
			w.TenantID, w.IntentID, w.ID, w.Generation, w.Lease, at))
	})
}
