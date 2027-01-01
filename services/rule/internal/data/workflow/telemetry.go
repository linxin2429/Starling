package workflow

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
	"github.com/linxin2429/Starling/pkg/mq/telemetry/journal"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	"github.com/linxin2429/Starling/services/rule/internal/observe"
)

// TelemetryLog 是规则服务读取遥测日志位置的入口。位置与缺口仍记入 rule_source_progress，与 EVENTS 用同一套规则。
type TelemetryLog struct {
	Log     *telemetry.Log
	State   *telemetry.State
	Journal *journal.Journal

	registered atomic.Bool
	mu         sync.Mutex
	reached    map[int]frontier // 由 mu 保护
}

// frontier 表示原始日志到 raw 为止的结果都已写入标准化日志，且当时的末尾不超过 frame。
type frontier struct{ raw, frame uint64 }

func (t *TelemetryLog) active() bool { return t != nil && t.registered.Load() }

// cut 固定一个分区的截点。先固定原始日志的末尾，处理器越过它之后再取标准化日志的末尾。
// 只取后者不够：处理器接管最长要 10 s，期间到期的缺报会把还没规范化的上报当成没有上报。
func (t *TelemetryLog) cut(ctx context.Context, p int, w *wf.Wake) (wf.LogCut, error) {
	out := wf.LogCut{Raw: w.SourceRawCut, Frame: w.SourceLogCut}
	if out.Frame != nil {
		return out, nil
	}
	if out.Raw == nil {
		tail, err := t.rawTail(ctx, p)
		if err != nil {
			return out, err
		}
		out.Raw = &tail
	}
	if *out.Raw == 0 {
		out.Frame = new(uint64)
		return out, nil
	}
	at, err := t.advance(ctx, p, *out.Raw)
	if err != nil {
		return out, err
	}
	if at.raw >= *out.Raw {
		out.Frame = &at.frame
	}
	return out, nil
}

// rawTail 返回原始日志的末尾。来源位置先于末尾读取，正常情况下不会超过它，超过说明日志被重建。
func (t *TelemetryLog) rawTail(ctx context.Context, p int) (uint64, error) {
	mark, err := t.State.SourcePosition(ctx, p)
	if err != nil {
		return 0, err
	}
	b, err := t.Log.Bounds(ctx, mq.StreamTelemetryRaw, p)
	if err != nil {
		return 0, err
	}
	if uint64(max(mark.Complete(), 0)) > b.Last {
		return 0, unavailable("遥测原始日志的末尾小于已处理的位置，须先核验来源")
	}
	return b.Last, nil
}

// advance 返回不早于 want 的进度。已知进度足够时直接复用，同时到期的窗口不必各自读取。
func (t *TelemetryLog) advance(ctx context.Context, p int, want uint64) (frontier, error) {
	t.mu.Lock()
	at := t.reached[p]
	t.mu.Unlock()
	if at.raw >= want {
		return at, nil
	}
	// 来源位置在写入标准化日志之后更新，所以先读它，再读末尾。
	mark, err := t.State.SourcePosition(ctx, p)
	if err != nil {
		return at, err
	}
	b, err := t.Log.Bounds(ctx, mq.StreamTelemetry, p)
	if err != nil {
		return at, err
	}
	at = frontier{raw: uint64(max(mark.Complete(), 0)), frame: b.Last}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.reached == nil {
		t.reached = make(map[int]frontier)
	}
	if at.raw > t.reached[p].raw {
		t.reached[p] = at
	}
	return at, nil
}

// windowRow 是一次窗口核对读取的来源进度。Settled 只对遥测日志有意义，是当前来源代在这条流上已处理到的位置，
// 空表示没有登记。读者按次序处理且不转存，位置以内的帧都有结论。
type windowRow struct {
	StreamName string
	Progress   sourceRow `gorm:"embedded"`
	Settled    *uint64
}

// include 把遥测日志的核对结果并入 check。
func (s *Sources) include(check *wf.SourceCheck, row *windowRow, q wf.SourceWindow) error {
	check.GapEnd = later(check.GapEnd, row.Progress.boundary())
	if row.Progress.retired() {
		if row.Settled != nil {
			return unavailable("本副本的来源代已归档，不能核对窗口")
		}
		// 旧日志不再有新的上报，归档时登记的缺口已覆盖此前的全部数据。
		return nil
	}
	if s.Telemetry == nil {
		return unavailable("遥测日志已登记，但本副本没有启用，不能核对窗口")
	}
	if row.Settled == nil {
		return unavailable("遥测日志的读者位置属于其他来源代")
	}
	// 其他副本可能先完成登记。本次还没有取截点，留到下一次结算。
	s.Telemetry.registered.Store(true)
	if err := s.current(&row.Progress); err != nil {
		return err
	}
	if q.Wake != nil {
		check.Pending = check.Pending || check.Log.Frame == nil || *row.Settled < *check.Log.Frame
	}
	return nil
}

func telemetryStream(p int) string { return mq.PartitionStreamName(mq.StreamTelemetry, p) }

// logRow 是归档与登记时读取的来源进度。
type logRow struct {
	StreamName string
	Progress   sourceRow `gorm:"embedded"`
}

// lockLog 让归档与登记依次执行，返回当前来源代已登记的分区和现有进度。多个副本同时启动时，
// 后执行的读到前一个的结果，不会重复归档，也不会清掉读者刚登记的缺口。
func (s *Sources) lockLog(tx *gorm.DB) (known []int, rows map[string]*sourceRow, err error) {
	if err := tx.Exec("SELECT pg_advisory_xact_lock(hashtextextended('iot:rule:telemetry-log',0))").Error; err != nil {
		return nil, nil, err
	}
	if err := tx.Raw("SELECT log_partition FROM telemetry_reader WHERE source_epoch=? AND reader=?",
		s.Epoch, telemetry.ReaderRule).Scan(&known).Error; err != nil {
		return nil, nil, err
	}
	streams := make([]string, s.Partitions)
	for p := range streams {
		streams[p] = telemetryStream(p)
	}
	var list []*logRow
	if err := tx.Raw("SELECT stream_name,"+progressColumns+` FROM rule_source_progress
 WHERE tenant_id=? AND stream_name IN ? AND durable=? ORDER BY stream_name FOR UPDATE`,
		audit.PlatformTenantID, streams, deviceSource).Scan(&list).Error; err != nil {
		return nil, nil, err
	}
	rows = make(map[string]*sourceRow, len(list))
	for _, r := range list {
		r.Progress.PartitionGapEnd = r.Progress.resolve()
		rows[r.StreamName] = &r.Progress
	}
	return known, rows, nil
}

// vacant 确认没有其他来源代的副本持有分区。它们可能仍在处理旧日志，此时改动进度会丢掉它们登记的缺口。
func (s *Sources) vacant(tx *gorm.DB) error {
	var held bool
	if err := tx.Raw(`SELECT EXISTS(SELECT 1 FROM telemetry_reader WHERE reader=? AND source_epoch<>?
 AND holder IS NOT NULL AND renewed_at>clock_timestamp()-?::bigint*interval '1 second')`,
		telemetry.ReaderRule, s.Epoch, int64(telemetry.LeaseTTL/time.Second)).Scan(&held).Error; err != nil {
		return err
	}
	if held {
		return unavailable("其他来源代的副本仍在读取遥测日志，等待它们退出")
	}
	return nil
}

// RetireLog 在当前来源代尚未登记时归档旧来源代的进度，返回是否已没有需要归档的内容。
// 归档后窗口不再等待旧日志，跨越归档缺口的窗口重新计时。
func (s *Sources) RetireLog(ctx context.Context) (bool, error) {
	// 从未启用过遥测日志的环境没有相关的流和授权，先查数据库，不向 NATS 发出请求。
	if pending, err := s.retirable(ctx); err != nil || !pending {
		return err == nil, err
	}
	// 开关仍按其他来源代打开，说明上报还在写入旧日志。来源代多半配置有误，归档会使窗口漏掉这些上报。
	sw, _, err := telemetry.NewState(s.Bus, s.Epoch).Switch(ctx)
	if err != nil && !errors.Is(err, telemetry.ErrUnregistered) {
		return false, err
	}
	if len(sw.Partitions) > 0 && sw.Epoch != s.Epoch.String() {
		return false, unavailable("遥测日志的开关仍按其他来源代打开，须核对 telemetry.source_epoch")
	}
	var retired map[string]*sourceRow
	err = s.transaction(ctx, func(tx *gorm.DB) error {
		known, rows, err := s.lockLog(tx)
		retired = rows
		if err != nil || len(known) > 0 {
			return err
		}
		maps.DeleteFunc(rows, func(_ string, row *sourceRow) bool { return row.retired() })
		if len(rows) == 0 {
			return nil
		}
		if err := s.vacant(tx); err != nil {
			return err
		}
		at := s.Store.now()
		for stream, row := range rows {
			row.retire(at)
			if err := s.save(tx, stream, deviceSource, row, at); err != nil {
				return err
			}
		}
		return nil
	})
	if err == nil {
		s.report(ctx, deviceSource, slices.Collect(maps.Values(retired))...)
	}
	return err == nil, err
}

// retirable 返回是否有旧来源代的进度等待归档。
func (s *Sources) retirable(ctx context.Context) (bool, error) {
	streams := make([]string, s.Partitions)
	for p := range streams {
		streams[p] = telemetryStream(p)
	}
	var found bool
	err := s.transaction(ctx, func(tx *gorm.DB) error {
		return tx.Raw(`SELECT EXISTS(SELECT 1 FROM rule_source_progress
  WHERE tenant_id=? AND stream_name IN ? AND durable=? AND gap_reason<>?)
 AND NOT EXISTS(SELECT 1 FROM telemetry_reader WHERE source_epoch=? AND reader=?)`,
			audit.PlatformTenantID, streams, deviceSource, sourceRetired,
			s.Epoch, telemetry.ReaderRule).Scan(&found).Error
	}, db.ReadOnly())
	return found, err
}

// RegisterLog 在名单包含规则读者时登记全部分区的起点，返回是否已登记。起点固定为 0：开关要等读者就绪才能打开，
// 此时日志必为空。未登记的分区已有数据说明顺序被破坏，从头或从末尾开始都会得出错误的窗口结论，因此拒绝。
func (s *Sources) RegisterLog(ctx context.Context) (bool, error) {
	t := s.Telemetry
	names, err := t.State.Readers(ctx)
	if err != nil || !slices.Contains(names, telemetry.ReaderRule) {
		return false, err
	}
	bounds := make([]telemetry.Bounds, s.Partitions)
	for p := range bounds {
		if bounds[p], err = t.Log.Bounds(ctx, mq.StreamTelemetry, p); err != nil {
			return false, err
		}
	}
	var replaced map[string]*sourceRow
	err = s.transaction(ctx, func(tx *gorm.DB) error {
		known, rows, err := s.lockLog(tx)
		if err != nil {
			return err
		}
		replaced = rows
		if len(known) < s.Partitions {
			if err := s.vacant(tx); err != nil {
				return err
			}
		}
		for p, b := range bounds {
			if err := s.registerPartition(tx, p, b, slices.Contains(known, p), rows[telemetryStream(p)]); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return false, err
	}
	s.report(ctx, deviceSource, slices.Collect(maps.Values(replaced))...)
	t.registered.Store(true)
	return true, nil
}

// registerPartition 登记一个分区。row 是现有的进度，没有时为空。当前来源代首次登记时，旧来源代的进度换成新流，
// 已登记过的只核对流的身份：同一来源代内重建流仍然封存，不能借重新登记解除。
func (s *Sources) registerPartition(
	tx *gorm.DB, p int, b telemetry.Bounds, known bool, row *sourceRow,
) error {
	at, since, stream := s.Store.now(), b.Created.UTC().Truncate(time.Microsecond), telemetryStream(p)
	var err error
	switch {
	case !known && b.Last != 0:
		return fmt.Errorf("%w: 分区 %d 在登记前已写到 %d", telemetry.ErrLost, p, b.Last)
	case known && row != nil && row.retired():
		return fmt.Errorf("%w: 分区 %d 的登记已归档，须更换来源代", telemetry.ErrLost, p)
	case row == nil:
		err = s.admit(tx, stream, deviceSource, &sourceRow{StreamSince: since, CheckedAt: at}, at)
	case !known:
		if !row.retired() {
			row.retire(at)
		}
		row.renew(since, at)
		err = s.save(tx, stream, deviceSource, row, at)
	}
	if err != nil {
		return err
	}
	return journal.Register(tx, s.Epoch, telemetry.ReaderRule, p, b.Created, 0)
}

// LogRegistered 返回当前来源代是否登记过遥测日志。登记后只关闭配置会使窗口漏算日志中的上报。
// 来源代没有配置时无法判断是否已换代，只要有登记就算。
func (s *Sources) LogRegistered(ctx context.Context) (bool, error) {
	var found bool
	err := s.transaction(ctx, func(tx *gorm.DB) error {
		return tx.Raw("SELECT EXISTS(SELECT 1 FROM telemetry_reader WHERE reader=? AND (source_epoch=? OR ?))",
			telemetry.ReaderRule, s.Epoch, s.Epoch == uuid.Nil).Scan(&found).Error
	}, db.ReadOnly())
	return found, err
}

// updateLog 更新一个分区的进度。换代后才退出的旧副本仍会巡检和登记缺口，它的位置与新流无关，必须拒绝。
func (s *Sources) updateLog(ctx context.Context, p int, mutate func(*sourceRow) error) error {
	return s.update(ctx, telemetryStream(p), deviceSource, nil, func(tx *gorm.DB, row *sourceRow) error {
		var own bool
		if err := tx.Raw(`SELECT EXISTS(SELECT 1 FROM telemetry_reader
 WHERE source_epoch=? AND reader=? AND log_partition=? AND stream_since=?)`,
			s.Epoch, telemetry.ReaderRule, p, row.StreamSince).Scan(&own).Error; err != nil {
			return err
		}
		if !own || row.retired() {
			return unavailable("遥测日志的进度已不属于本副本的来源代")
		}
		return mutate(row)
	})
}

// InspectLog 核对一个分区的日志身份与读者进度。身份变化时封存，之后的核对都失败，直到人工核验或更换来源代。
func (s *Sources) InspectLog(ctx context.Context, p int) error {
	t := s.Telemetry
	// 位置先于末尾读取，正常情况下不会超过末尾。
	done, err := t.Journal.Position(ctx, telemetry.ReaderRule, p)
	if err != nil {
		return err
	}
	b, err := t.Log.Bounds(ctx, mq.StreamTelemetry, p)
	if err != nil {
		return err
	}
	if _, err := t.rawTail(ctx, p); err != nil {
		return err
	}
	now := s.Store.now()
	return s.updateLog(ctx, p, func(row *sourceRow) error {
		if !row.StreamSince.Equal(b.Created.UTC().Truncate(time.Microsecond)) || b.Last < done {
			row.replace(now, observe.GapStreamReplaced)
			return nil
		}
		if now.Before(row.CheckedAt) {
			return nil
		}
		row.follow(b, done, now)
		if !row.StalledSince.IsZero() && now.Sub(row.StalledSince) >= time.Minute {
			s.Store.Metrics.Blocked(ctx, observe.SourceStalled)
		}
		return nil
	})
}

// LoseFrames 登记一段没有得出结论的帧。owners 为空表示认不出设备，影响整个分区。调用方须先登记成功，再推进读者位置。
func (s *Sources) LoseFrames(
	ctx context.Context, p int, from, to uint64, reason observe.GapReason, owners []wf.SourceOwner,
) error {
	if err := s.loseDevices(ctx, owners, reason); err != nil {
		return err
	}
	return s.updateLog(ctx, p, func(row *sourceRow) error {
		row.lose(from, to, s.Store.now(), reason, len(owners) > 0)
		return nil
	})
}

// SweepLog 删除长期离线的副本登记。
func (s *Sources) SweepLog(ctx context.Context) error {
	return s.Telemetry.Journal.Forget(ctx, telemetry.ReaderRule)
}
