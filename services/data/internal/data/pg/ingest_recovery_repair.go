package pg

import (
	"context"
	"reflect"
	"strings"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
)

// RecordReplayWitness 只记录原信封到实际新增物理位置的对应关系。无权改进度、标记成功或补旧位。
func (e Evidence) RecordReplayWitness(ctx context.Context, w coverage.ReplayWitness) error {
	return e.withTenant(ctx, w.TenantID, func(tx *gorm.DB) error {
		h, err := activeEpoch(tx)
		if err != nil {
			return err
		}
		if h.SourceEpoch != w.Epoch || h.HardLoss || !w.Valid() || e.Clock == nil {
			return coverage.ErrEvidence
		}
		now := e.Clock.Now()
		const put = `INSERT INTO data_replay_witness(id,tenant_id,source_epoch,stream,original_seq,target_seq,
 isolated_seq,mid,source_partition,uplink_seq,require_plan,wire_digest,envelope_digest,created_at,updated_at)
 VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`
		return one(tx.Exec(put, idgen.New(), w.TenantID, w.Epoch, w.Stream, w.Original, w.Target, w.Isolated, w.MID,
			w.Partition, w.Uplink, w.RequirePlan, w.WireDigest, w.EnvelopeDigest, now, now))
	})
}

// 新位置必须由正常的处理凭证或落库确认置位。原位置必须确实缺位且严格位于初始边界之后。
// 位序与 coverage.Progress.Apply 的字节内低位在前一致，按目标位读取，不把尾值当成连续前缀。
func replayProof(tx *gorm.DB, epoch uuid.UUID, key *coverage.ReplayWitness) (*coverage.ReplayWitness, error) {
	if key == nil || key.TenantID == uuid.Nil || key.Original < 1 || key.Stream == "" {
		return nil, coverage.ErrEvidence
	}
	const query = `SELECT w.tenant_id,w.source_epoch AS epoch,w.mid AS "MID",w.stream,w.original_seq AS original,
 w.target_seq AS target,w.isolated_seq AS isolated,w.source_partition AS partition,
 w.uplink_seq AS uplink,w.require_plan,w.wire_digest,w.envelope_digest
 FROM data_replay_witness w JOIN ingest_progress p ON p.source_epoch=w.source_epoch AND p.stream=w.stream
 JOIN ingest_bitmap proved ON proved.progress_id=p.id AND proved.block_no=(w.target_seq-1)/8192
 LEFT JOIN ingest_bitmap missing ON missing.progress_id=p.id AND missing.block_no=(w.original_seq-1)/8192
 WHERE w.tenant_id=? AND w.source_epoch=? AND w.stream=? AND w.original_seq=?
 AND p.frozen_reason IS NULL AND p.base_seq<w.original_seq AND p.contiguous_seq<w.original_seq
 AND get_bit(proved.bits,((w.target_seq-1)%8192)::int)=1
 AND COALESCE(get_bit(missing.bits,((w.original_seq-1)%8192)::int),0)=0
 ORDER BY w.target_seq LIMIT 1`
	var w coverage.ReplayWitness
	if err := one(tx.Raw(query, key.TenantID, epoch, key.Stream, key.Original).Scan(&w)); err != nil {
		return nil, err
	}
	if err := verifyOriginal(tx, &w); err != nil {
		return nil, err
	}
	return &w, nil
}

const incidentProof = `tenant_id=? AND incident_id=? AND state='open' AND cause IN ('write','missing')
 AND repair_seq IS NULL AND watermarks->>'stream'=? AND watermarks->>'epoch'=?
 AND (watermarks->>'sequence')::bigint=?`

func verifyOriginal(tx *gorm.DB, w *coverage.ReplayWitness) error {
	if w.Uplink > 0 {
		_, err := replayBoundary(tx, coverage.ReplayOrigin{
			Epoch: w.Epoch, Partition: w.Partition, Sequence: w.Uplink, Isolated: w.Original,
			Stream: w.Stream, RequirePlan: w.RequirePlan,
		})
		return err
	}
	if w.RequirePlan || !strings.HasPrefix(w.Stream, mq.StreamEvents+"_") {
		return coverage.ErrEvidence
	}
	id := coverage.IncidentKey(w.Epoch, w.Stream, w.Original)
	var item struct{ ID uuid.UUID }
	return one(tx.Raw("SELECT id FROM coverage_gap WHERE "+incidentProof,
		w.TenantID, id, w.Stream, w.Epoch.String(), w.Original).Scan(&item))
}

func repairPosition(tx *gorm.DB, r *coverage.RecoveryRequest, parts int) error {
	w, err := replayProof(tx, r.Epoch, r.Witness)
	if err != nil {
		return err
	}
	if !reflect.DeepEqual(w, r.Witness) {
		return coverage.ErrEvidence
	}
	var row progressRow
	if err := one(tx.Raw(progressSQL+" AND stream=? FOR UPDATE", r.Epoch, w.Stream).Scan(&row)); err != nil {
		return err
	}
	if row.FrozenReason != "" || len(row.MaxEventSeq) != parts {
		return coverage.ErrEvidence
	}
	// 已确认的新位置将其下游上界持久化在同一进度行，无需复制或重新推导输出。
	_, changed, err := mergeBlocks(tx, row.progress(), coverage.Completion{
		Stream: w.Stream, Sequences: []int64{w.Original}, MaxEventSeq: make([]int64, parts),
	})
	if err != nil {
		return err
	}
	if !changed {
		return coverage.ErrEvidence
	}
	if w.Uplink > 0 {
		return nil
	}
	// 此处不结案。受影响的原始、镜像或状态范围必须继续等正常固定检查点核实。
	id := coverage.IncidentKey(w.Epoch, w.Stream, w.Original)
	const update = `UPDATE coverage_gap SET cause='write',updated_at=clock_timestamp(),updated_by='system:data'
 WHERE ` + incidentProof
	return one(tx.Exec(update, w.TenantID, id, w.Stream, w.Epoch.String(), w.Original))
}
