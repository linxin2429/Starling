package data

import (
	"context"
	"fmt"
	"slices"

	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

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

// DisableAppsByOwner 实现 biz.AppOwnerRepo：先对负责人的有效应用 FOR UPDATE 读出禁用前的值（按 ID 升序取锁），再一条
// UPDATE … RETURNING 禁用并带回禁用后的值，一次查询补全角色（前后值的角色相同），供级联审计记录前后值。
// 锁在调用方（DisableUser / DeleteUser）的 iam_user、session 之后。
func (r *RevokerRepo) DisableAppsByOwner(ctx context.Context, tenantID, ownerID uuid.UUID) ([]biz.OwnedApp, error) {
	var before []appModel
	err := r.d.conn(ctx).Select(appColumns).Clauses(clause.Locking{Strength: clause.LockingStrengthUpdate}).
		Where("tenant_id = ? AND owner_user_id = ? AND state = 'active'", tenantID, ownerID).Order("id").
		Find(&before).Error
	if err != nil {
		return nil, wrap("禁用负责人的应用", err)
	}
	if len(before) == 0 {
		return []biz.OwnedApp{}, nil
	}
	ids := make([]uuid.UUID, len(before))
	for i := range before {
		ids[i] = before[i].ID
	}
	var after []appModel
	err = r.d.conn(ctx).Model(&after).Clauses(returning(appColumns...)).
		Where("tenant_id = ? AND id IN ?", tenantID, ids).
		Updates(map[string]any{
			"state": string(biz.AppStateDisabled), "revision": gorm.Expr("revision + 1"), "updated_at": r.d.now(),
			"updated_by": biz.CreatedBy(ctx),
		}).Error
	if err != nil {
		return nil, wrap("禁用负责人的应用", err)
	}
	roles, err := NewRoleRepo(r.d).SubjectRoleIDs(ctx, tenantID, biz.SubjectApp, ids)
	if err != nil {
		return nil, err
	}
	apps, err := ownedAppsWithValues(before, after, roles)
	if err != nil {
		return nil, err
	}
	return r.withKeys(ctx, tenantID, apps)
}

// ownedAppsWithValues 按 ID 对齐禁用前后的行，构造带前后值的 OwnedApp（顺序同 before）。
func ownedAppsWithValues(before, after []appModel, roles map[uuid.UUID][]uuid.UUID) ([]biz.OwnedApp, error) {
	updated := make(map[uuid.UUID]*appModel, len(after))
	for i := range after {
		updated[after[i].ID] = &after[i]
	}
	apps := make([]biz.OwnedApp, 0, len(before))
	for i := range before {
		row, ok := updated[before[i].ID]
		if !ok {
			return nil, fmt.Errorf("禁用负责人的应用: 应用 %s 已锁定却未被更新", before[i].ID)
		}
		old, err := appFromModel(&before[i])
		if err != nil {
			return nil, err
		}
		cur, err := appFromModel(row)
		if err != nil {
			return nil, err
		}
		ids := roles[old.ID]
		apps = append(apps, biz.OwnedApp{
			AppID: cur.ID, DisplayName: cur.DisplayName, Disabled: true,
			Before: &biz.AppView{App: old, RoleIDs: slices.Clone(ids)}, After: &biz.AppView{App: cur, RoleIDs: ids},
		})
	}
	return apps, nil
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
