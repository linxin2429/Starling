package pg

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/v2"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

type semanticPath struct {
	ID     uuid.UUID `json:"id"`
	Path   string    `json:"path"`
	Kind   string    `json:"kind"`
	Unit   string    `json:"unit"`
	Scale  string    `json:"scale"`
	Digest string    `json:"digest"`
}

func pathDigest(p schema.SemanticPath) string {
	// P3 物模型尚无自动单位换算，存储比例恒为一，语义变化仍需新的可信边界。
	digest := sha256.Sum256([]byte(strings.Join([]string{p.Path, p.Column, p.Kind, p.Unit, "1"}, "\x00")))
	return hex.EncodeToString(digest[:])
}

func semanticPaths(dir schema.Directory, mirror bool) []semanticPath {
	var out []semanticPath
	for id, prop := range dir {
		for p := range prop.Paths(id) {
			if mirror && !p.Numeric {
				continue
			}
			out = append(out, semanticPath{
				ID: idgen.New(), Path: p.Path, Kind: p.Kind, Unit: p.Unit, Scale: "1", Digest: pathDigest(p),
			})
		}
	}
	slices.SortFunc(out, func(a, b semanticPath) int { return strings.Compare(a.Path, b.Path) })
	return out
}

// RegisterModel 每次回源只按来源各做一次集合写入。旧缓存不能把高版本或冻结路径解冻。
// 首次启用前原始展示查询仍可正常使用，不能据此构造资格。
func (e Evidence) RegisterModel(ctx context.Context, key schema.Key, version int64, dir schema.Directory) error {
	if version <= 0 || key.ProductID == uuid.Nil {
		return coverage.ErrEvidence
	}
	return e.withTenant(ctx, key.TenantID, func(tx *gorm.DB) error {
		var active bool
		if err := tx.Raw("SELECT EXISTS(SELECT 1 FROM ingest_health)").Scan(&active).Error; err != nil || !active {
			return err
		}
		h, err := activeEpoch(tx)
		if err != nil {
			return err
		}
		now := e.Clock.Now().UTC().Truncate(time.Millisecond)
		for _, src := range []string{coverage.Raw, coverage.Mirror} {
			if err := ensureTenant(tx, key.TenantID, src, &h); err != nil {
				return err
			}
			m := modelChange{
				Tenant: key.TenantID, Product: key.ProductID, Version: version, Source: src, Epoch: h.SourceEpoch,
				Now: now, Start: h.SourceFrom,
			}
			if err := m.record(tx, dir); err != nil {
				return err
			}
		}
		return nil
	})
}

type modelChange struct {
	Tenant, Product, Epoch uuid.UUID
	Source                 string
	Version                int64
	Start, Now             time.Time
}

func (m *modelChange) record(tx *gorm.DB, dir schema.Directory) error {
	const insert = `INSERT INTO data_coverage(id,tenant_id,source,product_id,source_epoch,source_from,
 complete_from,model_version,checked_at) VALUES (?,?,?,?,?,?,?,?,?)
 ON CONFLICT (tenant_id,source,product_id,property_path) DO NOTHING`
	if err := tx.Exec(insert, idgen.New(), m.Tenant, m.Source, m.Product, m.Epoch,
		m.Start, m.Start, m.Version, m.Now).Error; err != nil {
		return err
	}
	var previous int64
	const lock = `SELECT model_version FROM data_coverage WHERE tenant_id=? AND source=? AND product_id=?
 AND property_path IS NULL AND source_epoch=? AND NOT frozen FOR UPDATE`
	if err := one(tx.Raw(lock, m.Tenant, m.Source, m.Product, m.Epoch).Scan(&previous)); err != nil {
		return err
	}
	if previous > m.Version {
		return biz.ErrCoverageIncomplete
	}
	if previous < m.Version {
		const update = `UPDATE data_coverage SET model_version=?,revision=revision+1,checked_at=?,updated_at=now()
 WHERE tenant_id=? AND source=? AND product_id=? AND property_path IS NULL AND source_epoch=?`
		if err := one(tx.Exec(update, m.Version, m.Now, m.Tenant, m.Source, m.Product, m.Epoch)); err != nil {
			return err
		}
	}
	paths := semanticPaths(dir, m.Source == coverage.Mirror)
	if len(paths) == 0 {
		return nil
	}
	start := m.Start
	if previous < m.Version {
		start = m.Now
	}
	raw, err := json.Marshal(paths)
	if err != nil {
		return err
	}
	var bounds []struct {
		PropertyPath    string
		CompatibleSince int64
		Frozen          bool
	}
	res := tx.Raw(registerPaths, string(raw), m.Tenant, m.Source, m.Product, m.Epoch,
		m.Start, start, start, m.Version, m.Version, m.Now).Scan(&bounds)
	if res.Error != nil {
		return res.Error
	}
	if len(paths) != len(bounds) {
		return coverage.ErrEvidence
	}
	for _, bound := range bounds {
		id, _, _ := strings.Cut(bound.PropertyPath, ".")
		prop := dir[id]
		prop.CompatibleSince = max(prop.CompatibleSince, bound.CompatibleSince)
		prop.Frozen = prop.Frozen || bound.Frozen
		dir[id] = prop
	}
	return nil
}

const registerPaths = `WITH paths AS (
 SELECT id,path,kind,unit,scale,digest FROM jsonb_to_recordset(?::jsonb)
 AS d(id uuid,path text,kind text,unit text,scale text,digest text)
)
INSERT INTO data_coverage AS c(id,tenant_id,source,product_id,property_path,source_epoch,source_from,
 model_from,complete_from,model_version,compatible_since,semantic_digest,value_type,unit,scale,checked_at)
SELECT id,?,?,?,path,?,?,?,?,?,?,decode(digest,'hex'),kind,unit,scale,? FROM paths ORDER BY path
ON CONFLICT (tenant_id,source,product_id,property_path) DO UPDATE SET
    frozen=c.frozen OR c.semantic_digest IS DISTINCT FROM EXCLUDED.semantic_digest
        OR EXCLUDED.model_version>c.model_version+1,
    model_version=EXCLUDED.model_version,
    revision=c.revision+CASE WHEN c.model_version<>EXCLUDED.model_version
        OR c.semantic_digest IS DISTINCT FROM EXCLUDED.semantic_digest THEN 1 ELSE 0 END,
    checked_at=EXCLUDED.checked_at,updated_at=now()
WHERE c.source_epoch=EXCLUDED.source_epoch AND c.model_version<=EXCLUDED.model_version
RETURNING property_path,compatible_since,frozen`
