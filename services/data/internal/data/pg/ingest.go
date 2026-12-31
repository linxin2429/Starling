package pg

import (
	"context"
	"crypto/sha256"
	"database/sql/driver"
	"encoding/json/v2"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	proof "github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
)

// Journal 仅面向 writer。所有确认与退役都在同一主库上校验不可变基线。
type Journal struct {
	DB         *db.DB
	Clock      clock.Clock
	Epoch      uuid.UUID
	Partitions int
	Owner      uuid.UUID
}

// seqs 与 bigint[] 之间只转换精确非负整数，避免 JSON 数字途经浮点或 ORM 展开切片。
type seqs []int64

func (seqs) GormDataType() string { return "bigint[]" }

func (s seqs) Value() (driver.Value, error) {
	if s == nil {
		return nil, nil
	}
	b := []byte{'{'}
	for i, v := range s {
		if v < 0 {
			return nil, coverage.ErrEvidence
		}
		if i > 0 {
			b = append(b, ',')
		}
		b = strconv.AppendInt(b, v, 10)
	}
	return string(append(b, '}')), nil
}

func (s *seqs) Scan(src any) error {
	if src == nil {
		*s = nil
		return nil
	}
	var value string
	switch v := src.(type) {
	case []byte:
		value = string(v)
	case string:
		value = v
	default:
		return coverage.ErrEvidence
	}
	if len(value) < 3 || value[0] != '{' || value[len(value)-1] != '}' {
		return coverage.ErrEvidence
	}
	out := make(seqs, 0, 1+strings.Count(value, ","))
	for item := range strings.SplitSeq(value[1:len(value)-1], ",") {
		n, err := strconv.ParseInt(item, 10, 64)
		if err != nil || n < 0 {
			return coverage.ErrEvidence
		}
		out = append(out, n)
	}
	*s = out
	return nil
}

func (j *Journal) transaction(ctx context.Context, fn func(*gorm.DB) error) error {
	return j.DB.InTx(ctx, func(ctx context.Context) error {
		tx := j.DB.Conn(ctx)
		if err := requirePrimary(tx); err != nil {
			return err
		}
		return fn(tx)
	}, db.TenantOptional())
}

func requirePrimary(tx *gorm.DB) error {
	var primary bool
	// 提升旧备库后也可能是读写主库。时间线变化须先核实已承诺的全部位，再经切换流程恢复。
	const writable = `SELECT CASE WHEN pg_is_in_recovery() THEN false
      ELSE current_setting('transaction_read_only')='off' AND NOT EXISTS(
        SELECT 1 FROM ingest_health WHERE db_timeline<>left(pg_walfile_name(pg_current_wal_lsn()),8))
      END`
	if err := tx.Raw(writable).Scan(&primary).Error; err != nil {
		return err
	}
	if !primary {
		return errors.Join(coverage.ErrIdentity, errors.New("接入证明只能在已核实的读写主库时间线上使用"))
	}
	return nil
}

func activationDigest(b *proof.Baseline, pools []string) ([]byte, error) {
	names := slices.Sorted(slices.Values(pools))
	raw, err := json.Marshal(struct {
		Baseline *proof.Baseline
		Pools    []string
	}{b, names})
	if err != nil {
		return nil, fmt.Errorf("编码接入配置: %w", err)
	}
	digest := sha256.Sum256(raw)
	return digest[:], nil
}

// Activate 在同一事务登记激活前的真实旧尾。多副本只能重用完全相同的切换清单，不能重置水位。
func (j *Journal) Activate(ctx context.Context, b *proof.Baseline, pools []string) error {
	if b == nil || b.Validate() != nil || b.Epoch != j.Epoch.String() || j.Partitions != len(b.Events) ||
		b.CapturedAt.After(j.Clock.Now().Add(2*time.Second)) || len(pools) == 0 || j.Owner == uuid.Nil {
		return coverage.ErrEvidence
	}
	digest, err := activationDigest(b, pools)
	if err != nil {
		return err
	}
	return j.transaction(ctx, func(tx *gorm.DB) error {
		if err := j.verifyActivation(tx); err != nil {
			return err
		}
		if err := initHealth(tx, b, digest); err != nil {
			return err
		}
		positions := slices.Concat(b.Uplink, []proof.Position{b.ScriptRetry}, b.Events)
		slices.SortFunc(positions, func(a, c proof.Position) int { return strings.Compare(a.Name, c.Name) })
		for _, pos := range positions {
			if err := j.initStream(tx, pos); err != nil {
				return err
			}
		}
		for p, g := range b.Guards {
			if err := initGC(tx, g, b.Plans[p].CreatedAt.UTC().Truncate(time.Microsecond)); err != nil {
				return err
			}
		}
		return nil
	})
}

// 首次切换与启动核实均串行化。若主库只恢复了一部分，不能把缺少的进度行当作新部署补零。
func (j *Journal) verifyActivation(tx *gorm.DB) error {
	if err := tx.Exec("SELECT pg_advisory_xact_lock(hashtextextended('data.ingest.activation',0))").Error; err != nil {
		return err
	}
	var valid bool
	const query = `WITH init AS (
        SELECT (SELECT count(source_partition) FROM ingest_health) AS partitions,
        (SELECT count(id) FROM ingest_progress p WHERE NOT EXISTS(
            SELECT 1 FROM ingest_retired_epoch r WHERE r.source_epoch=p.source_epoch)) AS streams,
        (SELECT count(id) FROM ingest_progress p WHERE p.stream LIKE 'TELEMETRY%' AND NOT EXISTS(
            SELECT 1 FROM ingest_retired_epoch r WHERE r.source_epoch=p.source_epoch)) AS logs,
        (SELECT count(id) FROM ingest_plan_gc g WHERE NOT EXISTS(
            SELECT 1 FROM ingest_retired_epoch r WHERE r.source_epoch=g.source_epoch)) AS guards
    ) SELECT (partitions=0 AND streams=0 AND guards=0 AND NOT EXISTS(SELECT id FROM ingest_bitmap)
        AND NOT EXISTS(SELECT id FROM ingest_checkpoint) AND NOT EXISTS(SELECT source_epoch FROM ingest_retired_epoch))
        OR (partitions=? AND streams-logs=2*partitions+1 AND logs IN (0,2*partitions) AND guards=partitions)
        FROM init`
	if err := tx.Raw(query, j.Partitions).Scan(&valid).Error; err != nil {
		return err
	}
	if !valid {
		return coverage.ErrIdentity
	}
	return nil
}

func initHealth(tx *gorm.DB, b *proof.Baseline, digest []byte) error {
	const query = `INSERT INTO ingest_health(id,source_partition,partition_count,source_epoch,
 source_from,baseline_digest,tail_seq,contiguous_seq) VALUES (?,?,?,?,?,?,?,?)
 ON CONFLICT (source_partition) DO NOTHING`
	for p, pos := range b.Events {
		if err := tx.Exec(query, idgen.New(), p, len(b.Events), b.Epoch, b.CapturedAt.UTC().Truncate(time.Millisecond),
			digest, pos.LastSeq, pos.LastSeq).Error; err != nil {
			return err
		}
	}
	var ok bool
	const verify = `SELECT count(*)=? AND bool_and(source_epoch=? AND partition_count=?
 AND baseline_digest=? AND NOT frozen) FROM ingest_health`
	if err := tx.Raw(verify, len(b.Events), b.Epoch, len(b.Events), digest).Scan(&ok).Error; err != nil {
		return err
	}
	if !ok {
		return coverage.ErrEvidence
	}
	return nil
}

func (j *Journal) initStream(tx *gorm.DB, pos proof.Position) error {
	const query = `INSERT INTO ingest_progress(id,source_epoch,stream,stream_created_at,
 base_seq,tail_seq,contiguous_seq,max_event_seq) VALUES (?,?,?,?,?,?,?,?::bigint[])
 ON CONFLICT (source_epoch,stream) DO NOTHING`
	created := pos.CreatedAt.UTC().Truncate(time.Microsecond)
	res := tx.Exec(query, idgen.New(), j.Epoch, pos.Name, created, pos.LastSeq, pos.LastSeq,
		pos.LastSeq, make(seqs, j.Partitions))
	if res.Error != nil || res.RowsAffected == 1 {
		return res.Error
	}
	var ok bool
	const verify = `SELECT base_seq=? AND stream_created_at=? AND frozen_reason IS NULL
 AND cardinality(max_event_seq)=? FROM ingest_progress WHERE source_epoch=? AND stream=?`
	if err := tx.Raw(verify, pos.LastSeq, created, j.Partitions, j.Epoch, pos.Name).Scan(&ok).Error; err != nil {
		return err
	}
	if !ok {
		return coverage.ErrEvidence
	}
	return nil
}

func initGC(tx *gorm.DB, g proof.Guard, created time.Time) error {
	const query = `INSERT INTO ingest_plan_gc(id,source_epoch,source_partition,block_size,
 guard_seq,retired_through,target_seq,purged_through,plan_created_at) VALUES (?,?,?,?,?,?,?,?,?)
 ON CONFLICT (source_epoch,source_partition) DO UPDATE SET plan_created_at=EXCLUDED.plan_created_at
 WHERE ingest_plan_gc.plan_created_at IS NULL AND ingest_plan_gc.block_size=EXCLUDED.block_size
 AND ingest_plan_gc.guard_seq>=EXCLUDED.guard_seq AND ingest_plan_gc.retired_through>=EXCLUDED.retired_through`
	res := tx.Exec(query, idgen.New(), g.Epoch, g.Partition, g.BlockSize, g.GuardSeq, g.RetiredThrough,
		g.RetiredThrough, g.RetiredThrough, created)
	if res.Error != nil || res.RowsAffected == 1 {
		return res.Error
	}
	var valid bool
	const verify = `SELECT block_size=? AND guard_seq>=? AND retired_through>=? AND plan_created_at=?
        FROM ingest_plan_gc WHERE source_epoch=? AND source_partition=?`
	check := tx.Raw(verify, g.BlockSize, g.GuardSeq, g.RetiredThrough, created, g.Epoch, g.Partition)
	if err := check.Scan(&valid).Error; err != nil {
		return err
	}
	if !valid {
		return coverage.ErrIdentity
	}
	return nil
}

type progressRow struct {
	ID                         uuid.UUID
	Stream                     string
	ContiguousSeq, MaxRetrySeq int64
	MaxEventSeq                seqs
	FrozenReason               string
}

func (r *progressRow) progress() coverage.Progress {
	return coverage.Progress{
		ID: r.ID, Stream: r.Stream, ContiguousSeq: r.ContiguousSeq,
		MaxRetrySeq: r.MaxRetrySeq, MaxEventSeq: r.MaxEventSeq,
	}
}

const progressSQL = `SELECT id,stream,contiguous_seq,max_retry_seq,max_event_seq,frozen_reason
 FROM ingest_progress WHERE source_epoch=?`

// Confirm 先按流名顺序锁定全部进度，再按块号读改写。任一来源不合法回滚整批。
func (j *Journal) Confirm(ctx context.Context, items []coverage.Completion) (int, bool, error) {
	batches, err := coverage.Combined(items, j.Partitions)
	if err != nil || len(batches) == 0 {
		return 0, false, coverage.ErrEvidence
	}
	names, write, err := j.validateBatches(batches)
	if err != nil {
		return 0, false, err
	}
	var pages int
	var changed bool
	err = j.transaction(ctx, func(tx *gorm.DB) error {
		if err := j.confirmWrite(tx, write); err != nil {
			return err
		}
		var rows []progressRow
		const query = progressSQL + ` AND stream IN ? ORDER BY stream COLLATE "C" FOR UPDATE`
		if err := tx.Raw(query, j.Epoch, names).Scan(&rows).Error; err != nil {
			return err
		}
		if len(rows) != len(batches) {
			return coverage.ErrEvidence
		}
		for i, b := range batches {
			if rows[i].FrozenReason != "" || len(rows[i].MaxEventSeq) != j.Partitions {
				return coverage.ErrEvidence
			}
			count, dirty, err := mergeBlocks(tx, rows[i].progress(), b)
			if err != nil {
				return err
			}
			pages += count
			changed = changed || dirty
		}
		return nil
	})
	return pages, changed, err
}

func (j *Journal) validateBatches(batches []coverage.Completion) ([]string, bool, error) {
	names := make([]string, len(batches))
	var written bool
	for i, b := range batches {
		if !j.knownStream(b) {
			return nil, false, coverage.ErrEvidence
		}
		names[i] = b.Stream
		written = written || b.Written
	}
	return names, written, nil
}

func (j *Journal) knownStream(b coverage.Completion) bool {
	if b.Stream == mq.StreamScriptRetry {
		return b.MaxRetrySeq == 0 && !b.Written
	}
	kind, suffix, ok := strings.Cut(b.Stream, "_")
	if !ok || suffix == "" || len(suffix) > 4 {
		return false
	}
	p, err := strconv.Atoi(suffix)
	if err != nil || p < 0 || p >= j.Partitions || strconv.Itoa(p) != suffix {
		return false
	}
	switch kind {
	case mq.StreamUplink:
		return !b.Written
	case mq.StreamEvents:
		return b.MaxRetrySeq == 0 && slices.Max(b.MaxEventSeq) == 0
	default:
		return false
	}
}

func mergeBlocks(tx *gorm.DB, p coverage.Progress, b coverage.Completion) (int, bool, error) {
	start := p.ContiguousSeq / coverage.BlockBits
	pages, err := loadPages(tx, p.ID, start, p.Pages(b))
	if err != nil {
		return 0, false, err
	}
	dirty, changed, err := p.Apply(b, pages)
	if err != nil || !changed {
		return 0, false, err
	}
	if err := saveBitmapPages(tx, p.ID, dirty); err != nil {
		return 0, false, err
	}
	next := p.ContiguousSeq / coverage.BlockBits
	if next > start {
		const clean = "DELETE FROM ingest_bitmap WHERE progress_id=? AND block_no<?"
		if err := tx.Exec(clean, p.ID, next).Error; err != nil {
			return 0, false, err
		}
	}
	const update = `UPDATE ingest_progress SET contiguous_seq=?,max_retry_seq=?,max_event_seq=?::bigint[],
 updated_at=now() WHERE id=? AND frozen_reason IS NULL`
	return len(dirty) + int(next-start), true, one(tx.Exec(update, p.ContiguousSeq,
		p.MaxRetrySeq, seqs(p.MaxEventSeq), p.ID))
}

func one(result *gorm.DB) error {
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != 1 {
		return coverage.ErrEvidence
	}
	return nil
}

type bitmapRow struct {
	BlockNo int64
	Bits    []byte
}

func loadPages(tx *gorm.DB, id uuid.UUID, start int64, other []int64) (coverage.Blocks, error) {
	const query = `SELECT block_no,bits FROM ingest_bitmap WHERE progress_id=?
 AND ((block_no>=? AND block_no<?) OR block_no IN ?) ORDER BY block_no FOR UPDATE`
	var rows []bitmapRow
	if err := tx.Raw(query, id, start, start+coverage.FoldLimit, other).Scan(&rows).Error; err != nil {
		return nil, err
	}
	pages := make(coverage.Blocks, len(rows))
	for _, row := range rows {
		pages[row.BlockNo] = row.Bits
	}
	return pages, nil
}

func saveBitmapPages(tx *gorm.DB, id uuid.UUID, dirty coverage.Blocks) error {
	if len(dirty) == 0 {
		return nil
	}
	keys := make([]int64, 0, len(dirty))
	for k := range dirty {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	const tail = ` ON CONFLICT(progress_id,block_no) DO UPDATE SET bits=EXCLUDED.bits,updated_at=now()`
	for batch := range slices.Chunk(keys, math.MaxUint16/4) {
		args := make([]any, 0, 4*len(batch))
		for _, k := range batch {
			args = append(args, idgen.New(), id, k, dirty[k])
		}
		values := strings.TrimSuffix(strings.Repeat("(?,?,?,?),", len(batch)), ",")
		if err := tx.Exec("INSERT INTO ingest_bitmap(id,progress_id,block_no,bits) VALUES "+values+tail,
			args...).Error; err != nil {
			return err
		}
	}
	return nil
}
