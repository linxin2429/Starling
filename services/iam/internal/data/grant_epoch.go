package data

import (
	"context"
	"fmt"
	"slices"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

type epochRow struct {
	ID    uuid.UUID `gorm:"column:id"`
	After int64     `gorm:"column:after_epoch"`
}

const (
	advanceGrantSQL = `UPDATE tenant_setting SET grant_epoch = grant_epoch + 1, updated_at = ?, updated_by = ?
 WHERE tenant_id = ? RETURNING tenant_id AS id, grant_epoch AS after_epoch`
	advanceAppSQL = `UPDATE app SET principal_epoch = principal_epoch + 1, updated_at = ?, updated_by = ?
 WHERE tenant_id = ? AND id = ? RETURNING id, principal_epoch AS after_epoch`
	// 删除用户的同一事务也会推进代次，故这里包含已软删除的行。
	advanceUserSQL = `UPDATE iam_user SET principal_epoch = principal_epoch + 1, updated_at = ?, updated_by = ?
 WHERE tenant_id = ? AND id = ? RETURNING id, principal_epoch AS after_epoch`
	advanceOwnedAppsSQL = `WITH owned AS MATERIALIZED (
  SELECT id FROM app WHERE tenant_id = ? AND owner_user_id = ? ORDER BY id FOR UPDATE
 )
 UPDATE app AS a SET principal_epoch = a.principal_epoch + 1, updated_at = ?, updated_by = ?
 FROM owned WHERE a.tenant_id = ? AND a.id = owned.id
 RETURNING a.id, a.principal_epoch AS after_epoch`
)

// AdvanceEpochs 实现 biz.VersionRepo。固定语句在原事务内原子加一，缺行或 bigint 溢出均使业务写入回滚。
func (r *VersionRepo) AdvanceEpochs(ctx context.Context, tid uuid.UUID, kind biz.EpochKind, id uuid.UUID) (
	[]biz.EpochStep, error,
) {
	tx, err := r.d.tx(ctx)
	if err != nil {
		return nil, err
	}
	now, actor := r.d.now(), biz.CreatedBy(ctx)
	var row epochRow
	var query string
	args := []any{now, actor, tid}
	target := kind
	switch kind {
	case biz.EpochGrant:
		query = advanceGrantSQL
	case biz.EpochUser, biz.EpochOwner:
		query, target = advanceUserSQL, biz.EpochUser
		args = append(args, id)
	case biz.EpochApp:
		query = advanceAppSQL
		args = append(args, id)
	default:
		return nil, fmt.Errorf("iam: 无效授权代次种类 %q", kind)
	}
	res := tx.Raw(query, args...).Scan(&row)
	if res.Error != nil {
		return nil, wrap("递增长期授权代次", res.Error)
	}
	if res.RowsAffected != 1 || row.ID != id || row.After <= 1 {
		return nil, errorx.Internal(errorx.ReasonInternal, "长期授权目标与锁定记录不符")
	}
	steps := []biz.EpochStep{{Kind: target, ID: row.ID, After: row.After}}
	if kind != biz.EpochOwner {
		return steps, nil
	}
	var apps []epochRow
	if err := tx.Raw(advanceOwnedAppsSQL, tid, id, now, actor, tid).Scan(&apps).Error; err != nil {
		return nil, wrap("递增负责人关联应用的授权代次", err)
	}
	slices.SortFunc(apps, func(a, b epochRow) int { return compareID(a.ID, b.ID) })
	for _, app := range apps {
		steps = append(steps, biz.EpochStep{Kind: biz.EpochApp, ID: app.ID, After: app.After})
	}
	return steps, nil
}
