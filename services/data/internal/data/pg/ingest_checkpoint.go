package pg

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
)

var errLease = errors.New("检查点租约已失效")

// Acquire 以第一分区的行锁生成部署内唯一的取样栅栏，租约时间只认主库时钟。
func (j *Journal) Acquire(ctx context.Context) (int64, error) {
	var version int64
	const lease = `UPDATE ingest_health SET lease_owner=?,
 lease_version=lease_version+CASE WHEN lease_owner=? AND lease_until>clock_timestamp() THEN 0 ELSE 1 END,
 lease_until=clock_timestamp()+interval '10 seconds',updated_at=now()
 WHERE source_epoch=? AND source_partition=0 AND NOT frozen
 AND (lease_owner IS NULL OR lease_owner=? OR lease_until<=clock_timestamp())
 RETURNING lease_version`
	err := j.transaction(ctx, func(tx *gorm.DB) error {
		return tx.Raw(lease, j.Owner, j.Owner, j.Epoch, j.Owner).Scan(&version).Error
	})
	return version, err
}

// Release 在正常退出时释放本副本的租约。已发出的控制请求仍受原意图和保护流栅栏约束。
func (j *Journal) Release(ctx context.Context) error {
	return j.transaction(ctx, func(tx *gorm.DB) error {
		const release = `UPDATE ingest_health SET lease_until=clock_timestamp(),updated_at=now()
 WHERE source_epoch=? AND source_partition=0 AND lease_owner=?`
		return tx.Exec(release, j.Epoch, j.Owner).Error
	})
}

func (j *Journal) leased(ctx context.Context, version int64, fn func(*gorm.DB) error) error {
	return j.transaction(ctx, func(tx *gorm.DB) error {
		const query = `SELECT clock_timestamp() FROM ingest_health
 WHERE source_epoch=? AND source_partition=0 AND lease_owner=? AND lease_version=?
 AND lease_until>clock_timestamp() AND NOT frozen FOR UPDATE`
		var now time.Time
		res := tx.Raw(query, j.Epoch, j.Owner, version).Scan(&now)
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected != 1 {
			return errLease
		}
		if j.Clock.Since(now).Abs() > 2*time.Second {
			return errors.New("检查点主库时钟超出允许误差")
		}
		return fn(tx)
	})
}

// Round 顺序为固定 U、等待真实上行处理、取 R、等待真实脚本处理、取 E、核实落库。
// 所有外部 INFO 均在事务外取得。换主或超时时不得使用已读但未持久化的结果。
func (j *Journal) Round(ctx context.Context, inspector coverage.Inspector) (coverage.Round, error) {
	var r coverage.Round
	version, err := j.Acquire(ctx)
	if err != nil {
		return r, err
	}
	if version == 0 {
		// 不持租约只能读已提交结果。缺号位图由持租者统计，其他副本清零旧值。
		err = j.transaction(ctx, func(tx *gorm.DB) error { return j.readCheckpoint(tx, &r) })
		return r, err
	}
	r.Lease = version
	// 布局只由持有租约的副本改变，与本轮在同一协程内先后执行，因此一轮之内不会变化。
	logs, err := j.Logged(ctx)
	if err != nil {
		return r, err
	}
	sample, err := j.sample(ctx, inspector, logs)
	if err != nil {
		return r, err
	}
	if err := j.capture(ctx, version, &sample); err != nil {
		return r, err
	}
	for range 3 {
		var targets pendingTargets
		if err := j.plan(ctx, &r, &targets); err != nil {
			return r, err
		}
		if len(targets.Retry)+len(targets.Events) == 0 {
			break
		}
		next, err := j.sample(ctx, inspector, logs)
		if err != nil {
			return r, err
		}
		if sample.Digest != next.Digest || sample.Leadership != next.Leadership || next.At.Before(sample.At) {
			return r, errors.New("下游截点采样期间拓扑发生变化")
		}
		if err := j.commitTargets(ctx, version, &targets, &next); err != nil {
			return r, err
		}
		sample = next
	}
	err = j.report(ctx, &r)
	return r, err
}

func (j *Journal) sample(ctx context.Context, inspector coverage.Inspector, logs bool) (coverage.Sample, error) {
	s, err := inspector.Sample(ctx, logs)
	if err != nil {
		return s, err
	}
	err = s.Validate(j.Partitions, j.Clock.Now())
	return s, err
}

func (j *Journal) capture(ctx context.Context, version int64, s *coverage.Sample) error {
	cut := s.At.UTC().Add(-2 * time.Second).Truncate(time.Millisecond)
	return j.leased(ctx, version, func(tx *gorm.DB) error {
		if err := j.detectStale(tx); err != nil {
			return err
		}
		if err := j.verifyTracks(tx, s); err != nil {
			return err
		}
		var last time.Time
		if err := tx.Raw(`SELECT cut_at FROM ingest_checkpoint WHERE source_epoch=?
 ORDER BY cut_at DESC LIMIT 1`, j.Epoch).Scan(&last).Error; err != nil {
			return err
		}
		if cut.Before(last) {
			return errors.New("新截点早于最近持久化的上行边界")
		}
		if !cut.Equal(last) {
			const insert = `INSERT INTO ingest_checkpoint(id,source_epoch,cut_at,topology_digest,uplink,
 state,lease_version,observed_at) VALUES (?,?,?,?,?::bigint[],'uplink',?,?)`
			if err := one(tx.Exec(insert, idgen.New(), j.Epoch, cut, s.Digest[:], seqs(s.Uplink),
				version, s.At)); err != nil {
				return err
			}
		}
		const health = `UPDATE ingest_health h SET blocked=h.incident_id IS NOT NULL,checked_at=?,tail_seq=p.tail_seq,
 contiguous_seq=p.contiguous_seq,revision=revision+CASE WHEN h.blocked AND h.incident_id IS NULL
 THEN 1 ELSE 0 END,updated_at=now()
 FROM ingest_progress p WHERE h.source_epoch=? AND h.source_epoch=p.source_epoch
 AND p.stream='EVENTS_'||h.source_partition AND NOT h.frozen`
		return tx.Exec(health, s.At, j.Epoch).Error
	})
}

type trackRow struct {
	Stream                 string
	StreamCreatedAt        time.Time
	TopologyDigest         []byte
	FrozenReason           string
	TailSeq, ContiguousSeq int64
}

// matches 判断取样结果仍是登记时的同一条流。
func (r *trackRow) matches(t *coverage.Track) bool {
	return t != nil && r.FrozenReason == "" && t.Tail >= r.TailSeq &&
		t.CreatedAt.Truncate(time.Microsecond).Equal(r.StreamCreatedAt) &&
		(len(r.TopologyDigest) == 0 || bytes.Equal(r.TopologyDigest, t.Digest[:]))
}

func (j *Journal) verifyTracks(tx *gorm.DB, s *coverage.Sample) error {
	var rows []trackRow
	const query = `SELECT stream,stream_created_at,topology_digest,frozen_reason,tail_seq,contiguous_seq
 FROM ingest_progress
 WHERE source_epoch=? ORDER BY stream COLLATE "C" FOR UPDATE`
	if err := tx.Raw(query, j.Epoch).Scan(&rows).Error; err != nil {
		return err
	}
	if len(rows) != len(s.Tracks) {
		return j.layoutChange(len(rows), s)
	}
	processed := processedStreams(s)
	tracks := make(map[string]*coverage.Track, len(s.Tracks))
	for i := range s.Tracks {
		tracks[s.Tracks[i].Stream] = &s.Tracks[i]
	}
	const update = `UPDATE ingest_progress SET tail_seq=?,topology_digest=COALESCE(topology_digest,?),
 consumers=COALESCE(consumers,?::jsonb),updated_at=now() WHERE source_epoch=? AND stream=?`
	for i := range rows {
		row := &rows[i]
		track := tracks[row.Stream]
		if !row.matches(track) {
			return fmt.Errorf("%w: %s 的流代、拓扑或流尾变化", coverage.ErrIdentity, row.Stream)
		}
		if n := processed[row.Stream]; n > row.ContiguousSeq {
			if err := one(tx.Exec(saveProcessed, n, j.Epoch, row.Stream)); err != nil {
				return err
			}
		}
		if len(row.TopologyDigest) != 0 && row.TailSeq == track.Tail {
			continue
		}
		if err := one(tx.Exec(update, track.Tail, track.Digest[:], string(track.Consumers),
			j.Epoch, row.Stream)); err != nil {
			return err
		}
	}
	return nil
}

type cutRow struct {
	ID                          uuid.UUID
	Uplink, Events, MaxEventSeq seqs
	MaxRetrySeq                 *int64
	RetrySeq                    int64
	CutAt                       time.Time
	State                       string
	Proven                      bool
}

type pendingTargets struct{ Retry, Events []cutRow }

func (j *Journal) plan(ctx context.Context, r *coverage.Round, out *pendingTargets) error {
	return j.leased(ctx, r.Lease, func(tx *gorm.DB) error {
		prefixes, err := j.prefixes(tx)
		if err != nil {
			return err
		}
		var cuts []cutRow
		// EVENTS 的早期缺位可能长期存在，不能占完全部 100 个名额，阻断独立的 U、R 处理与计划退役。
		const query = `WITH pending AS (
            (SELECT id FROM ingest_checkpoint WHERE source_epoch=? AND state='uplink' ORDER BY cut_at LIMIT 34)
            UNION ALL
            (SELECT id FROM ingest_checkpoint WHERE source_epoch=? AND state='retry' ORDER BY cut_at LIMIT 33)
            UNION ALL
            (SELECT id FROM ingest_checkpoint WHERE source_epoch=? AND state='events' ORDER BY cut_at LIMIT 33))
            SELECT id,uplink,max_retry_seq,retry_seq,max_event_seq,events,state,cut_at,` + checkpointProof + ` AS proven
            FROM ingest_checkpoint c WHERE id IN(SELECT id FROM pending) ORDER BY cut_at FOR UPDATE`
		if err := tx.Raw(query, j.Epoch, j.Epoch, j.Epoch).Scan(&cuts).Error; err != nil {
			return err
		}
		for i := range cuts {
			view, ok := prefixes.For(len(cuts[i].Uplink), j.Partitions)
			if !cuts[i].Proven || !ok {
				return coverage.ErrIdentity
			}
			if err := planCut(tx, &cuts[i], &view, out, r.Lease); err != nil {
				return err
			}
		}
		return nil
	})
}

func (j *Journal) prefixes(tx *gorm.DB) (coverage.Prefixes, error) {
	var rows []progressRow
	var out coverage.Prefixes
	if err := tx.Exec(settleLogs, telemetry.ReaderTimeseries, j.Epoch).Error; err != nil {
		return out, err
	}
	if err := tx.Raw(progressSQL+` ORDER BY stream COLLATE "C" FOR UPDATE`, j.Epoch).Scan(&rows).Error; err != nil {
		return out, err
	}
	out.EventOutput = make([]int64, j.Partitions)
	byName := make(map[string]int64, len(rows))
	for i := range rows {
		row := &rows[i]
		if row.FrozenReason != "" || len(row.MaxEventSeq) != j.Partitions {
			return out, coverage.ErrIdentity
		}
		p := row.progress()
		if err := foldRest(tx, &p); err != nil {
			return out, err
		}
		byName[row.Stream] = p.ContiguousSeq
		out.RetryOutput = max(out.RetryOutput, row.MaxRetrySeq)
		coverage.MergeVector(out.EventOutput, row.MaxEventSeq)
	}
	sources := (len(byName) - 1) / 2
	if len(byName) != 2*sources+1 || sources != j.Partitions && sources != 2*j.Partitions {
		return out, coverage.ErrIdentity
	}
	out.Retry = byName[mq.StreamScriptRetry]
	// 标准化日志的截点直接取流尾，没有需要另外合并的产出上界。
	out.EventOutput = append(out.EventOutput, make([]int64, sources-j.Partitions)...)
	for n := range sources {
		source, target := sourceStreams(n, j.Partitions)
		out.Uplink = append(out.Uplink, byName[source])
		out.Events = append(out.Events, byName[target])
	}
	return out, nil
}

// foldRest 用空确认接续上次事务未能在 32 页内折叠完的连续后缀。遥测日志没有位图。
func foldRest(tx *gorm.DB, p *coverage.Progress) error {
	if p.ContiguousSeq%coverage.BlockBits != 0 || p.ContiguousSeq == 0 || telemetryStream(p.Stream) {
		return nil
	}
	_, changed, err := mergeBlocks(tx, *p, coverage.Completion{Stream: p.Stream})
	if err != nil || !changed {
		return err
	}
	check := tx.Raw("SELECT contiguous_seq FROM ingest_progress WHERE id=?", p.ID)
	return one(check.Scan(&p.ContiguousSeq))
}

func planCut(tx *gorm.DB, cut *cutRow, p *coverage.Prefixes, out *pendingTargets, lease int64) error {
	switch cut.State {
	case coverage.Uplink:
		if !coverage.Covers(p.Uplink, cut.Uplink) {
			return nil
		}
		if cut.MaxRetrySeq == nil {
			cut.MaxRetrySeq = new(p.RetryOutput)
			const save = `UPDATE ingest_checkpoint SET max_retry_seq=?,lease_version=?,updated_at=now()
 WHERE id=? AND state='uplink' AND max_retry_seq IS NULL`
			if err := one(tx.Exec(save, p.RetryOutput, lease, cut.ID)); err != nil {
				return err
			}
		}
		out.Retry = append(out.Retry, *cut)
	case coverage.Retry:
		if p.Retry < cut.RetrySeq {
			return nil
		}
		if cut.MaxEventSeq == nil {
			cut.MaxEventSeq = slices.Clone(p.EventOutput)
			const save = `UPDATE ingest_checkpoint SET max_event_seq=?::bigint[],lease_version=?,updated_at=now()
 WHERE id=? AND state='retry' AND max_event_seq IS NULL`
			if err := one(tx.Exec(save, cut.MaxEventSeq, lease, cut.ID)); err != nil {
				return err
			}
		}
		out.Events = append(out.Events, *cut)
	case coverage.Events:
		if !coverage.Covers(p.Events, cut.Events) {
			return nil
		}
		if !coverage.Covers(p.Uplink, cut.Uplink) || p.Retry < cut.RetrySeq {
			return coverage.ErrIdentity
		}
		const ready = `UPDATE ingest_checkpoint SET state='ready',settled_at=clock_timestamp(),lease_version=?,
 updated_at=now() WHERE id=? AND state='events'`
		return one(tx.Exec(ready, lease, cut.ID))
	}
	return nil
}

func (j *Journal) commitTargets(ctx context.Context, version int64, t *pendingTargets, s *coverage.Sample) error {
	return j.leased(ctx, version, func(tx *gorm.DB) error {
		if err := j.detectStale(tx); err != nil {
			return err
		}
		if err := j.verifyTracks(tx, s); err != nil {
			return err
		}
		const retry = `UPDATE ingest_checkpoint SET state='retry',retry_seq=?,lease_version=?,updated_at=now()
 WHERE source_epoch=? AND id=? AND state='uplink' AND max_retry_seq=? AND retry_seq IS NULL`
		for i := range t.Retry {
			cut := &t.Retry[i]
			target := max(*cut.MaxRetrySeq, s.Retry)
			if err := one(tx.Exec(retry, target, version, j.Epoch, cut.ID, *cut.MaxRetrySeq)); err != nil {
				return err
			}
		}
		const events = `UPDATE ingest_checkpoint SET state='events',events=?::bigint[],lease_version=?,updated_at=now()
 WHERE source_epoch=? AND id=? AND state='retry' AND max_event_seq=?::bigint[] AND events IS NULL`
		for i := range t.Events {
			cut := &t.Events[i]
			if len(cut.MaxEventSeq) > len(s.Events) {
				return coverage.ErrIdentity
			}
			// 登记遥测日志之前固定的截点只需要原有来源的目标。
			target := seqs(slices.Clone(s.Events[:len(cut.MaxEventSeq)]))
			coverage.MergeVector(target, cut.MaxEventSeq)
			if err := one(tx.Exec(events, target, version, j.Epoch, cut.ID, cut.MaxEventSeq)); err != nil {
				return err
			}
		}
		return nil
	})
}
