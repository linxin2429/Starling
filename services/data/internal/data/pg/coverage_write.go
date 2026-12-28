package pg

import (
	"context"
	"encoding/json/v2"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/ingest"
)

// WriteModels 以本副本核准的上线代次核对共享的主库路径登记，防止本地缓存落后于冻结操作。
type WriteModels struct {
	Evidence Evidence
	Epoch    uuid.UUID
}

type writePath struct {
	Index   int       `json:"idx"`
	Product uuid.UUID `json:"product"`
	Version int64     `json:"version"`
	Source  string    `json:"source"`
	Path    string    `json:"path"`
	Digest  string    `json:"digest"`
}

func expectedPaths(paths []ingest.ModelPath) []writePath {
	expected := make([]writePath, 0, len(paths))
	for i, p := range paths {
		raw := writePath{
			Index: i, Product: p.ProductID, Version: p.Version, Source: coverage.Raw,
			Path: p.Field.Path, Digest: pathDigest(p.Field),
		}
		expected = append(expected, raw)
		if p.Mirror {
			raw.Source = coverage.Mirror
			expected = append(expected, raw)
		}
	}
	return expected
}

// Limits 一次按租户和精确路径核对所有实际版本。缺失记录不能证明不兼容，须重试。
// 无版本的旧上报只允许写入自本代起一直可信的原始路径。
func (w WriteModels) Limits(ctx context.Context, tenant uuid.UUID,
	paths []ingest.ModelPath,
) (ingest.ModelLimits, error) {
	payload, err := json.Marshal(expectedPaths(paths))
	if err != nil {
		return nil, err
	}
	var limits ingest.ModelLimits
	err = w.Evidence.withTenant(ctx, tenant, func(tx *gorm.DB) error {
		h, err := activeEpoch(tx)
		if err != nil {
			return err
		}
		if h.SourceEpoch != w.Epoch {
			return biz.ErrCoverageIncomplete
		}
		// 不跨外部写入持锁。一次查询同时核实路径和产品级冻结，不信任缓存中的版本上界。
		const query = `WITH expected AS (
 SELECT idx,product,version,source,path,digest FROM jsonb_to_recordset(?::jsonb)
 AS d(idx int,product uuid,version bigint,source text,path text,digest text)
), matched AS (
 SELECT x.idx, c.id IS NOT NULL AND r.id IS NOT NULL AND t.id IS NOT NULL AND c.semantic_digest IS NOT NULL
 AND c.model_from IS NOT NULL AND c.compatible_since IS NOT NULL AND c.model_version>=x.version
 AND r.model_version=c.model_version AND c.compatible_since<=c.model_version
 AND (b.effective_at IS NULL OR b.effective_at=c.model_from AND b.model_version=c.compatible_since) AS present,
 t.frozen OR r.frozen OR c.frozen OR c.semantic_digest<>decode(x.digest,'hex')
 OR CASE WHEN x.version=0 THEN c.model_from>c.source_from OR b.effective_at IS NOT NULL
 ELSE c.compatible_since>x.version END AS invalid,b.effective_at
 FROM expected x
 LEFT JOIN data_coverage c ON c.tenant_id=? AND c.source_epoch=? AND c.source=x.source
 AND c.product_id=x.product AND c.property_path=x.path
 LEFT JOIN data_coverage r ON r.tenant_id=c.tenant_id AND r.source_epoch=c.source_epoch AND r.source=c.source
 AND r.product_id=c.product_id AND r.property_path IS NULL
 LEFT JOIN data_coverage t ON t.tenant_id=c.tenant_id AND t.source_epoch=c.source_epoch AND t.source=c.source
 AND t.product_id IS NULL AND t.property_path IS NULL
 LEFT JOIN LATERAL (SELECT effective_at,model_version FROM data_model_boundary
 WHERE tenant_id=c.tenant_id AND product_id=c.product_id AND property_path=c.property_path
 ORDER BY effective_at DESC LIMIT 1) b ON true
) SELECT idx,bool_and(present IS TRUE) AS present,
 CASE WHEN bool_and(invalid IS FALSE) THEN max(effective_at) END AS boundary FROM matched
 WHERE present IS NOT TRUE OR invalid IS NOT FALSE OR effective_at IS NOT NULL GROUP BY idx`
		var rows []struct {
			Idx      int
			Present  bool
			Boundary time.Time
		}
		if err := tx.Raw(query, string(payload), tenant, w.Epoch).Scan(&rows).Error; err != nil {
			return err
		}
		for _, row := range rows {
			if !row.Present || row.Idx < 0 || row.Idx >= len(paths) {
				return biz.ErrCoverageIncomplete
			}
			if limits == nil {
				limits = make(ingest.ModelLimits)
			}
			limits[paths[row.Idx]] = row.Boundary
		}
		return nil
	})
	return limits, err
}
