package pg

import (
	"context"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

// 模型回源在事务外单独进行。执行时只做精确比对，不能以新值改写已签名清单。
func (a *Recovery) resolveModel(ctx context.Context, key *coverage.ModelWitness, apply bool) error {
	if a.Models == nil || !key.HasTarget() {
		return coverage.ErrEvidence
	}
	k := schema.Key{TenantID: key.TenantID, ProductID: key.ProductID}
	field, version, err := schema.ResolvePath(ctx, a.Models, k, key.Path)
	if err != nil {
		return err
	}
	fresh := *key
	fresh.Version, fresh.Kind, fresh.Unit = version, field.Kind, field.Unit
	fresh.Numeric, fresh.Digest = field.Numeric, pathDigest(field)
	if apply {
		if fresh != *key {
			return coverage.ErrIdentity
		}
		return fresh.Validate()
	}
	*key = fresh
	return nil
}

// 只允许核定已由 schema 登记、实际冻结且上下级均为当前代的路径。
// 签署后包括原语义在内的任一修订变动均要求重新取证。
func inspectModel(tx *gorm.DB, epoch uuid.UUID, key *coverage.ModelWitness) (*coverage.ModelWitness, error) {
	if key == nil || epoch == uuid.Nil {
		return nil, coverage.ErrEvidence
	}
	out := *key
	out.RawRevision, out.MirrorRevision, out.Previous = 0, 0, ""
	const query = `SELECT p.source,p.revision,encode(p.semantic_digest,'hex') AS digest
 FROM data_coverage p
 JOIN data_coverage r ON r.tenant_id=p.tenant_id AND r.source=p.source AND r.source_epoch=p.source_epoch
 AND r.product_id=p.product_id AND r.property_path IS NULL
 JOIN data_coverage t ON t.tenant_id=p.tenant_id AND t.source=p.source AND t.source_epoch=p.source_epoch
 AND t.product_id IS NULL AND t.property_path IS NULL
 WHERE p.tenant_id=? AND p.product_id=? AND p.property_path=? AND p.source_epoch=?
 AND p.source IN ('raw','mirror') AND p.frozen AND NOT r.frozen AND NOT t.frozen
 AND r.model_version=p.model_version AND p.model_version=? AND p.model_from IS NOT NULL
 AND p.compatible_since IS NOT NULL AND p.semantic_digest IS NOT NULL
 ORDER BY p.source DESC FOR UPDATE OF p,r,t NOWAIT`
	var rows []struct {
		Source, Digest string
		Revision       int64
	}
	if err := tx.Raw(query, key.TenantID, key.ProductID, key.Path, epoch, key.Version).Scan(&rows).Error; err != nil {
		return nil, err
	}
	for _, row := range rows {
		if out.Previous != "" && out.Previous != row.Digest {
			return nil, coverage.ErrIdentity
		}
		out.Previous = row.Digest
		if row.Source == coverage.Raw {
			out.RawRevision = row.Revision
		} else {
			out.MirrorRevision = row.Revision
		}
	}
	if err := out.Validate(); err != nil {
		return nil, err
	}
	return &out, nil
}

func recoverModel(tx *gorm.DB, r *coverage.RecoveryRequest, at time.Time) error {
	// 等所有旧消息可能带入的未来 300 秒采样和 2 秒时钟偏差过界后才解冻。
	// 本次切点向上对齐到毫秒，任何已经建立的更严格下界均保留。
	if !at.After(r.IssuedAt.Add(302*time.Second)) || !at.Before(r.ExpiresAt) {
		return coverage.ErrEvidence
	}
	m, err := inspectModel(tx, r.Epoch, r.Model)
	if err != nil {
		return err
	}
	if *m != *r.Model {
		return coverage.ErrIdentity
	}
	start := at.UTC().Add(time.Millisecond - time.Nanosecond).Truncate(time.Millisecond)
	const update = `UPDATE data_coverage SET model_from=GREATEST(model_from,source_from,?),
 complete_from=GREATEST(complete_from,model_from,source_from,loss_through,?),compatible_since=?,
 semantic_digest=decode(?,'hex'),value_type=?,unit=?,scale='1',frozen=false,revision=revision+1,
 checked_at=?,updated_at=?,updated_by='system:data'
 WHERE tenant_id=? AND product_id=? AND property_path=? AND source_epoch=? AND model_version=?
 AND source=? AND frozen AND revision=? AND semantic_digest=decode(?,'hex')
 AND model_from<? AND source_from<?`
	write := func(src string, rev int64) error {
		return one(tx.Exec(update, start, start, m.Version, m.Digest, m.Kind, m.Unit, at, at, m.TenantID,
			m.ProductID, m.Path, r.Epoch, m.Version, src, rev, m.Previous, start, start))
	}
	if err := write(coverage.Raw, m.RawRevision); err != nil {
		return err
	}
	if m.Numeric {
		if err := write(coverage.Mirror, m.MirrorRevision); err != nil {
			return err
		}
	}
	// 后续语义切换会覆盖当前 model_from。普通交互聚合仍需核对更早的每一个切点。
	const insert = `INSERT INTO data_model_boundary(id,tenant_id,product_id,property_path,model_version,
 effective_at,previous_digest,semantic_digest,created_at,updated_at)
 VALUES(?,?,?,?,?,?,decode(?,'hex'),decode(?,'hex'),?,?)`
	return one(tx.Exec(insert, r.ID, m.TenantID, m.ProductID, m.Path, m.Version, start, m.Previous, m.Digest, at, at))
}
