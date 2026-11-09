package data

import (
	"context"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// RevokerRepo 实现 biz.SessionRevokeRepo 与 biz.AppOwnerRepo（T1 共享写端口）。
type RevokerRepo struct{ d *Data }

var (
	_ biz.SessionRevokeRepo = (*RevokerRepo)(nil)
	_ biz.AppOwnerRepo      = (*RevokerRepo)(nil)
)

// NewRevokerRepo 创建会话吊销与负责人应用仓储。
func NewRevokerRepo(d *Data) *RevokerRepo { return &RevokerRepo{d: d} }

// revokeSessions 把 where 选中的活动会话置为已吊销（UPDATE … RETURNING id，用于 token.revoked）。
func (r *RevokerRepo) revokeSessions(ctx context.Context, reason, where string, args ...any,
) ([]uuid.UUID, error) {
	now := r.d.now()
	var rows []sessionRef
	err := r.d.conn(ctx).Model(&rows).Clauses(returning("id")).Where(where, args...).
		Updates(map[string]any{
			"state": "revoked", "revoked_at": now, "revoke_reason": reason, "revision": gorm.Expr("revision + 1"),
			"updated_at": now, "updated_by": biz.CreatedBy(ctx),
		}).Error
	if err != nil {
		return nil, err
	}
	ids := make([]uuid.UUID, len(rows))
	for i, row := range rows {
		ids[i] = row.ID
	}
	return ids, nil
}

// RevokeUserSessions 实现 biz.SessionRevokeRepo。
func (r *RevokerRepo) RevokeUserSessions(ctx context.Context, tenantID, userID uuid.UUID, reason string,
	except uuid.UUID,
) ([]uuid.UUID, error) {
	ids, err := r.revokeSessions(ctx, reason, "tenant_id = ? AND user_id = ? AND state = 'active' AND id <> ?",
		tenantID, userID, except)
	if err != nil {
		return nil, wrap("吊销用户会话", err)
	}
	return ids, nil
}

// RevokeSessions 实现 biz.SessionRevokeRepo。
func (r *RevokerRepo) RevokeSessions(ctx context.Context, tenantID, userID uuid.UUID, ids []uuid.UUID,
	reason string,
) ([]uuid.UUID, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	out, err := r.revokeSessions(ctx, reason, "tenant_id = ? AND user_id = ? AND state = 'active' AND id IN ?",
		tenantID, userID, ids)
	if err != nil {
		return nil, wrap("吊销会话", err)
	}
	return out, nil
}

// DisableAppsByOwner 实现 biz.AppOwnerRepo。
func (r *RevokerRepo) DisableAppsByOwner(ctx context.Context, tenantID, ownerID uuid.UUID) ([]biz.OwnedApp, error) {
	var rows []appRef
	err := r.d.conn(ctx).Model(&rows).Clauses(returning("id", "display_name")).
		Where("tenant_id = ? AND owner_user_id = ? AND state = 'active'", tenantID, ownerID).
		Updates(map[string]any{
			"state": "disabled", "revision": gorm.Expr("revision + 1"), "updated_at": r.d.now(),
			"updated_by": biz.CreatedBy(ctx),
		}).Error
	if err != nil {
		return nil, wrap("禁用负责人的应用", err)
	}
	apps := make([]biz.OwnedApp, 0, len(rows))
	for _, row := range rows {
		apps = append(apps, biz.OwnedApp{AppID: row.ID, DisplayName: row.DisplayName, Disabled: true})
	}
	return r.withKeys(ctx, tenantID, apps)
}

// ListAppsByOwner 实现 biz.AppOwnerRepo。
func (r *RevokerRepo) ListAppsByOwner(ctx context.Context, tenantID, ownerID uuid.UUID) ([]biz.OwnedApp, error) {
	var rows []appRef
	err := r.d.conn(ctx).Where("tenant_id = ? AND owner_user_id = ?", tenantID, ownerID).Order("id").Find(&rows).Error
	if err != nil {
		return nil, wrap("读取负责人的应用", err)
	}
	apps := make([]biz.OwnedApp, 0, len(rows))
	for _, row := range rows {
		apps = append(apps, biz.OwnedApp{AppID: row.ID, DisplayName: row.DisplayName})
	}
	return r.withKeys(ctx, tenantID, apps)
}

// withKeys 一次查询补全应用的访问密钥（PG-41）。
func (r *RevokerRepo) withKeys(ctx context.Context, tenantID uuid.UUID, apps []biz.OwnedApp) ([]biz.OwnedApp, error) {
	if len(apps) == 0 {
		return apps, nil
	}
	ids := make([]uuid.UUID, len(apps))
	idx := make(map[uuid.UUID]int, len(apps))
	for i, a := range apps {
		ids[i], idx[a.AppID] = a.AppID, i
	}
	var keys []accessKeyRef
	err := r.d.conn(ctx).Where("tenant_id = ? AND app_id IN ?", tenantID, ids).Order("app_id, access_key_id").
		Find(&keys).Error
	if err != nil {
		return nil, wrap("读取应用的访问密钥", err)
	}
	for _, k := range keys {
		i := idx[k.AppID]
		apps[i].AccessKeyIDs = append(apps[i].AccessKeyIDs, k.AccessKeyID)
	}
	return apps, nil
}
