package pg

import (
	"context"
	"encoding/json/v2"
	"math"
	"slices"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/latest"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// VerifyFill 区分已完成普通历史查询与拥有全链加速证据。旧未来点要求纳入普通查询区间。
func (e Evidence) VerifyFill(ctx context.Context, t latest.Trigger, dbs []route.Database,
	dir schema.Directory,
) (latest.Verification, error) {
	var verified latest.Verification
	if t.FillID == uuid.Nil || t.FillTime.IsZero() || t.FillTime.After(e.Clock.Now().Add(2*time.Second)) ||
		t.Sequence == 0 || t.Sequence > math.MaxInt64 || t.Version <= 0 || len(dir) == 0 {
		return verified, biz.ErrCoverageIncomplete
	}
	req := coverage.Request{
		TenantID: t.TenantID, ProductID: t.ProductID, DeviceID: t.DeviceID,
		Source: coverage.Raw, End: e.Clock.Now().Add(302 * time.Second),
	}
	err := e.withTenant(ctx, t.TenantID, func(tx *gorm.DB) error {
		snapshot, err := e.TxCoverage(ctx, tx, req)
		if err != nil {
			return err
		}
		if !slices.Equal(snapshot.Databases, dbs) {
			return biz.ErrCoverageIncomplete
		}
		progress, err := stored(tx, snapshot.Epoch, t.Stream, coverage.Sequence(t.Sequence))
		if err != nil {
			return err
		}
		if !progress {
			return biz.ErrIngestPending
		}
		verified = latest.Verification{
			Epoch: snapshot.Epoch, Revision: snapshot.Revision,
			RouteRevision: snapshot.RouteRevision,
		}
		prior, err := verifyPaths(tx, &t, dir, &verified)
		if err != nil {
			return err
		}
		// 冷填期间发布的新列可能晚于固定的 K。只要无缺口、模型已确认、历史可读，
		// 仍可从本次完成时刻起保守等待 302 秒，但不能用 K 前的检查点缩短等待。
		if !prior || t.FillTime.Before(snapshot.CompleteFrom) {
			return nil
		}
		const checkpoint = `SELECT EXISTS (SELECT 1 FROM ingest_checkpoint c WHERE source_epoch=?
 AND ` + checkpointProof + ` AND state='ready' AND settled_at IS NOT NULL AND cut_at>=? AND settled_at<=?)`
		return tx.Raw(checkpoint, snapshot.Epoch, t.FillTime, e.Clock.Now()).Scan(&verified.Accelerated).Error
	})
	return verified, err
}

// stored 判断来源位置及之前的事件是否已写入时序库。标准化日志直接查读者的位置与未决，
// 登记行每轮检查点才结转一次，据它判断会把刚写完的事件当成未完成。
func stored(tx *gorm.DB, epoch uuid.UUID, stream string, seq int64) (bool, error) {
	var ok bool
	if kind, p, log := mq.ParseTelemetryStream(stream); log && kind == mq.StreamTelemetry {
		const settled = `SELECT EXISTS (SELECT 1 FROM ingest_progress p WHERE p.source_epoch=? AND p.stream=?
 AND p.frozen_reason IS NULL AND (` + settledPosition + `)>=?)`
		err := tx.Raw(settled, epoch, stream, telemetry.ReaderTimeseries, p, seq).Scan(&ok).Error
		return ok, err
	}
	const complete = `SELECT EXISTS (SELECT 1 FROM ingest_progress WHERE source_epoch=?
 AND stream=? AND contiguous_seq>=? AND frozen_reason IS NULL)`
	err := tx.Raw(complete, epoch, stream, seq).Scan(&ok).Error
	return ok, err
}

func verifyPaths(tx *gorm.DB, t *latest.Trigger, dir schema.Directory, out *latest.Verification) (bool, error) {
	expected := make(map[string]string, len(dir))
	for id, p := range dir {
		if p.Frozen || t.Version < p.CompatibleSince {
			return false, biz.ErrCoverageIncomplete
		}
		for field := range p.Paths(id) {
			expected[field.Path] = pathDigest(field)
		}
	}
	if len(expected) == 0 {
		return false, biz.ErrCoverageIncomplete
	}
	digests, err := json.Marshal(expected)
	if err != nil {
		return false, err
	}
	var row struct {
		Version, Revision, Columns int64
		Valid, Prior               bool
	}
	// 封存旧代会给每条路径写入 loss_through=source_from。该已结案旧区间不属于新代，
	// 超过新代起点的路径损失仍拒绝，覆盖下界晚于 K 时不得加速。
	const query = `SELECT count(*) AS columns,max(model_version) AS version,sum(revision)::bigint AS revision,
 bool_and((NOT frozen AND compatible_since<=? AND model_version>=?
 AND coalesce(encode(semantic_digest,'hex')=jsonb_extract_path_text(?::jsonb,property_path),false)
 AND (loss_through IS NULL OR loss_through<=source_from) AND model_from IS NOT NULL) IS TRUE) AS valid,
 bool_and(GREATEST(model_from,source_from,complete_from)<=?) AS prior FROM data_coverage
 WHERE tenant_id=? AND product_id=? AND property_path IS NOT NULL AND source='raw' AND source_epoch=?`
	if err := tx.Raw(query, t.Version, t.Version, string(digests), t.FillTime, t.TenantID, t.ProductID,
		out.Epoch).Scan(&row).Error; err != nil {
		return false, err
	}
	if row.Columns != int64(len(expected)) || !row.Valid {
		return false, biz.ErrCoverageIncomplete
	}
	out.Complete = true
	out.ModelVersion = row.Version
	out.Revision += row.Revision
	return row.Prior, nil
}
