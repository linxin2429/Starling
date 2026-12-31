package pg

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"hash"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/data/ingress"
)

type recoveryState struct {
	SourceEpoch                   uuid.UUID
	SourceFrom                    time.Time
	Partitions                    int
	WriterDigest, BaselineDigest  []byte
	Timeline, StoredTimeline, WAL string
	Frozen, Busy, HardLoss        bool
}

// 离线作业使用迁移所有者，仍强制 RLS。短时阻止新的进度、位图、意图、租户和健康写入。
// 未到期的写入租约、并发恢复或任何其他持有者均要求先重新核实。
func lockRecovery(tx *gorm.DB) error {
	var ok bool
	const allowed = `SELECT NOT (rolsuper OR rolbypassrls OR pg_is_in_recovery()) AND
 current_setting('transaction_read_only')='off' AND current_setting('row_security')='on'
 AND pg_has_role(current_user,relowner,'USAGE')
 AND pg_try_advisory_xact_lock(hashtextextended('data.ingest.activation',0))
 FROM pg_roles,pg_class WHERE rolname=current_user AND pg_class.oid='ingest_recovery_audit'::regclass`
	if err := tx.Raw(allowed).Scan(&ok).Error; err != nil {
		return err
	}
	if !ok {
		return errors.New("恢复作业要求独占、启用 RLS 的主库迁移账号")
	}
	const lock = `LOCK TABLE ingest_health,ingest_progress,ingest_bitmap,ingest_checkpoint,
 ingest_plan_gc,tenant_storage,ingest_retired_epoch,ingest_recovery_audit,data_replay_witness,
 coverage_gap IN SHARE ROW EXCLUSIVE MODE NOWAIT`
	if err := tx.Exec(lock).Error; err != nil {
		return err
	}
	return tx.Exec("SET LOCAL TIME ZONE 'UTC'").Error
}

func observeRecovery(tx *gorm.DB, epoch uuid.UUID) (recoveryState, []byte, error) {
	var state recoveryState
	const query = `SELECT source_epoch,source_from,partition_count AS partitions,db_timeline AS stored_timeline,
 left(pg_walfile_name(pg_current_wal_lsn()),8) AS timeline,pg_current_wal_insert_lsn()::text AS wal,
 baseline_digest,(SELECT writer_digest FROM ingest_health WHERE source_partition=0) AS writer_digest,
 bool_or(frozen) AS frozen,bool_or(hard_loss) AS hard_loss,
 bool_or(coalesce(lease_until>clock_timestamp(),false)) AS busy
 FROM ingest_health GROUP BY source_epoch,source_from,partition_count,db_timeline,baseline_digest
 HAVING count(*)=partition_count AND min(source_partition)=0 AND max(source_partition)=partition_count-1
 AND count(*)=(SELECT count(*) FROM ingest_health)`
	if err := one(tx.Raw(query).Scan(&state)); err != nil {
		return state, nil, err
	}
	if state.SourceEpoch != epoch || state.Busy {
		return state, nil, coverage.ErrIdentity
	}
	sum, err := recoveryDigest(tx, epoch)
	return state, sum, err
}

// 逐条流式归并固定长度散列，纳入实际位图、所有已知产出、检查点、保护意图及本次租户集合。
// 只保留摘要，不把大表、消息内容或设备数据带到审批文件。固定 UTC 避免连接时区差异。
func recoveryDigest(tx *gorm.DB, epoch uuid.UUID) ([]byte, error) {
	h := sha256.New()
	const row = `SELECT sha256(convert_to(to_jsonb(t)::text,'UTF8')) FROM `
	for i, q := range []string{
		row + "ingest_health t WHERE source_epoch=? ORDER BY id",
		row + "ingest_progress t WHERE source_epoch=? ORDER BY id",
		row + "ingest_bitmap t JOIN ingest_progress p ON p.id=t.progress_id WHERE p.source_epoch=? ORDER BY t.id",
		row + "ingest_checkpoint t WHERE source_epoch=? ORDER BY id",
		row + "ingest_plan_gc t WHERE source_epoch=? ORDER BY id",
		"SELECT sha256(uuid_send(id)) FROM tenant_storage WHERE ?::uuid IS NOT NULL ORDER BY id",
	} {
		_, _ = h.Write([]byte{byte(i)})
		if err := hashRecoveryRows(tx, h, q, epoch); err != nil {
			return nil, err
		}
	}
	return h.Sum(nil), nil
}

func hashRecoveryRows(tx *gorm.DB, h hash.Hash, q string, epoch uuid.UUID) (result error) {
	rows, err := tx.Raw(q, epoch).Rows()
	if err != nil {
		return err
	}
	defer func() { result = errors.Join(result, rows.Close()) }()
	for rows.Next() {
		var digest []byte
		if err := rows.Scan(&digest); err != nil {
			return err
		}
		_, _ = h.Write(digest)
	}
	return rows.Err()
}

func checkRecoveryClock(tx *gorm.DB, s *recoveryState, r *coverage.RecoveryRequest, apply bool) error {
	if r.Action != coverage.Seal && r.Action != coverage.Activate &&
		(s.Frozen || s.HardLoss || s.StoredTimeline != r.Timeline) {
		return coverage.ErrIdentity
	}
	if !apply {
		return nil
	}
	if r.Action != coverage.Timeline {
		if s.Timeline != r.Timeline {
			return coverage.ErrIdentity
		}
		return nil
	}
	// 提升后的主库须真实回放达到切换前签署的原主库实际提交上界。
	// 新主库自行生成的 WAL 即使数值更大也不能证明旧记录已回放。
	var replayed bool
	const check = `SELECT coalesce(pg_last_wal_replay_lsn()>=?::pg_lsn,false)`
	if err := tx.Raw(check, r.WAL).Scan(&replayed).Error; err != nil {
		return err
	}
	if !replayed || s.Timeline <= r.Timeline {
		return coverage.ErrIdentity
	}
	return nil
}

func verifyRecoveryTracks(tx *gorm.DB, epoch uuid.UUID, v *ingress.RecoveryView, r *coverage.RecoveryRequest) error {
	w := r.Witness
	var rows []struct {
		Stream                              string
		StreamCreatedAt                     time.Time
		TopologyDigest                      []byte
		MaxRetrySeq, TailSeq, ContiguousSeq int64
		MaxEventSeq                         seqs
		FrozenReason                        string
	}
	const query = `SELECT stream,stream_created_at,topology_digest,max_retry_seq,max_event_seq,tail_seq,
 contiguous_seq,frozen_reason FROM ingest_progress WHERE source_epoch=?`
	if err := tx.Raw(query, epoch).Scan(&rows).Error; err != nil {
		return err
	}
	s := &v.Sample
	tracks := make(map[string]coverage.Track, len(s.Tracks))
	for _, track := range s.Tracks {
		tracks[track.Stream] = track
	}
	if !validReplayTarget(w, len(rows), tracks) {
		return coverage.ErrEvidence
	}
	for idx := range rows {
		row := &rows[idx]
		t, ok := tracks[row.Stream]
		if r.Action == coverage.RecoverModel && t.Tail != row.ContiguousSeq {
			return coverage.ErrEvidence
		}
		if !ok || row.FrozenReason != "" || t.Tail < max(row.TailSeq, row.ContiguousSeq) ||
			!t.CreatedAt.Truncate(time.Microsecond).Equal(row.StreamCreatedAt) ||
			!bytes.Equal(t.Digest[:], row.TopologyDigest) || row.MaxRetrySeq > s.Retry ||
			!coverage.Covers(s.Events[:min(len(s.Events), len(row.MaxEventSeq))], row.MaxEventSeq) {
			return fmt.Errorf("%w: %s", coverage.ErrIdentity, row.Stream)
		}
	}
	return verifyRecoveryGuards(tx, epoch, v)
}

func validReplayTarget(w *coverage.ReplayWitness, n int, tracks map[string]coverage.Track) bool {
	return n == len(tracks) && (w == nil || w.Target <= tracks[w.Stream].Tail)
}

func verifyRecoveryGuards(tx *gorm.DB, epoch uuid.UUID, v *ingress.RecoveryView) error {
	const query = `SELECT g.source_partition,g.guard_seq,g.retired_through,g.block_size,g.plan_created_at
 FROM ingest_plan_gc g JOIN ingest_progress u ON g.source_epoch=u.source_epoch
 AND u.stream='UPLINK_'||g.source_partition WHERE g.source_epoch=? AND g.intent IS NULL
 AND g.purge_until IS NULL AND g.retired_through<=u.contiguous_seq ORDER BY g.source_partition`
	var rows []struct {
		SourcePartition                     int
		GuardSeq, RetiredThrough, BlockSize int64
		PlanCreatedAt                       time.Time
	}
	if err := tx.Raw(query, epoch).Scan(&rows).Error; err != nil {
		return err
	}
	if len(rows) != len(v.Guards) {
		return coverage.ErrEvidence
	}
	for p, g := range v.Guards {
		row := rows[p]
		if !row.PlanCreatedAt.Equal(v.PlanCreatedAt[p]) || row.SourcePartition != p ||
			row.GuardSeq != g.GuardSeq || row.RetiredThrough != g.RetiredThrough ||
			row.BlockSize != g.BlockSize || g.RetiredThrough > v.Sample.Uplink[p] {
			return coverage.ErrIdentity
		}
	}
	var valid bool
	const verify = `SELECT NOT EXISTS(SELECT id FROM ingest_checkpoint c WHERE source_epoch=?
 AND state<>'gap' AND NOT (` + checkpointProof + `))`
	if err := tx.Raw(verify, epoch).Scan(&valid).Error; err != nil {
		return err
	}
	if !valid {
		return coverage.ErrEvidence
	}
	return nil
}
