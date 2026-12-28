package pg

import (
	"encoding/json/v2"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/inspection"
)

type seedRow struct {
	ID, DeviceID, ProductID uuid.UUID
	CutAt                   time.Time
	Epoch, Rank             int64
	EffectiveAt             *time.Time
}

func insertSeeds(tx *gorm.DB, b inspection.Baseline, seeds []inspection.Seed, now time.Time) (int, error) {
	var initial, created []seedRow
	for i := range seeds {
		s := &seeds[i]
		p := s.Prefix
		if s.DeviceID == uuid.Nil || s.ProductID == uuid.Nil || !p.Valid() || p.CutAt.After(now) {
			return 0, biz.ErrCoverageIncomplete
		}
		row := seedRow{
			ID: idgen.New(), DeviceID: s.DeviceID, ProductID: s.ProductID,
			CutAt: p.CutAt, Epoch: p.Epoch, Rank: p.Rank,
		}
		if p.Epoch > 0 {
			row.EffectiveAt = &p.EffectiveAt
		}
		if s.Creation {
			if p.CutAt.Before(b.CutAt) || p.Epoch != 0 {
				return 0, biz.ErrCoverageIncomplete
			}
			created = append(created, row)
		} else {
			if !b.FinishedAt.IsZero() || !p.CutAt.Equal(b.CutAt) {
				return 0, biz.ErrCoverageIncomplete
			}
			initial = append(initial, row)
		}
	}
	if err := writeSeeds(tx, b, initial, false); err != nil {
		return 0, err
	}
	return len(initial), writeSeeds(tx, b, created, true)
}

func writeSeeds(tx *gorm.DB, b inspection.Baseline, items []seedRow, creation bool) error {
	if len(items) == 0 {
		return nil
	}
	data, err := json.Marshal(items)
	if err != nil {
		return err
	}
	// 固定设备顺序，与 writer 相同。冲突只可补未初始化项或废弃的旧批次，同批重页必须失败。
	const insert = `INSERT INTO status_prefix AS p(id,tenant_id,device_id,product_id,source_epoch,cut_at,
 epoch,rank,effective_at,empty_prefix,source,coverage_revision,route_revision,
 bootstrap_batch_id,fold_cursor,status_gap_revision)
 SELECT "ID",?,"DeviceID","ProductID",?,"CutAt","Epoch","Rank","EffectiveAt","Epoch"=0,?,?,?,?::uuid,?::jsonb,
 (SELECT revision FROM data_coverage WHERE tenant_id=? AND source='status' AND product_id IS NULL
 AND property_path IS NULL AND source_epoch=?)
 FROM jsonb_to_recordset(?::jsonb) AS x("ID" uuid,"DeviceID" uuid,"ProductID" uuid,"CutAt" timestamptz,
 "Epoch" bigint,"Rank" bigint,"EffectiveAt" timestamptz) ORDER BY "DeviceID"
 ON CONFLICT (tenant_id,device_id) DO UPDATE SET cut_at=excluded.cut_at,epoch=excluded.epoch,rank=excluded.rank,
 effective_at=CASE WHEN (p.epoch,p.rank)=(excluded.epoch,excluded.rank)
 THEN least(p.effective_at,excluded.effective_at) ELSE excluded.effective_at END,
 empty_prefix=excluded.empty_prefix,source=excluded.source,
 coverage_revision=excluded.coverage_revision,route_revision=excluded.route_revision,
 status_gap_revision=excluded.status_gap_revision,
 bootstrap_batch_id=excluded.bootstrap_batch_id,status_revision=p.status_revision+1,
 fold_cursor=excluded.fold_cursor,updated_at=now()
 WHERE p.product_id=excluded.product_id AND p.source_epoch=excluded.source_epoch
 AND (p.source='pending' OR (excluded.source='device' AND p.bootstrap_batch_id IS NOT NULL
 AND p.bootstrap_batch_id<>excluded.bootstrap_batch_id AND p.cut_at=excluded.cut_at))
 AND (p.epoch,p.rank)<=(excluded.epoch,excluded.rank)`
	source := "device"
	var batch, marker any = b.BatchID, `{"Seed":true}`
	if creation {
		source, batch, marker = "creation", nil, nil
	}
	res := tx.Exec(insert, b.TenantID, b.SourceEpoch, source, b.Revision, b.RouteRevision, batch, marker,
		b.TenantID, b.SourceEpoch, string(data))
	if res.Error != nil {
		return res.Error
	}
	if !creation && res.RowsAffected != int64(len(items)) {
		return biz.ErrCoverageIncomplete
	}
	return nil
}
