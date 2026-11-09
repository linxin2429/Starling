package data

import (
	"context"

	"github.com/google/uuid"

	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/data/sqlcgen"
)

// RevokerRepo 实现 biz.SessionRevokeRepo 与 biz.AppOwnerRepo（T1 共享写端口）。
type RevokerRepo struct{ d *Data }

var (
	_ biz.SessionRevokeRepo = (*RevokerRepo)(nil)
	_ biz.AppOwnerRepo      = (*RevokerRepo)(nil)
)

// NewRevokerRepo 创建会话吊销与负责人应用仓储。
func NewRevokerRepo(d *Data) *RevokerRepo { return &RevokerRepo{d: d} }

// RevokeUserSessions 实现 biz.SessionRevokeRepo。
func (r *RevokerRepo) RevokeUserSessions(ctx context.Context, tenantID, userID uuid.UUID, reason string,
	except uuid.UUID,
) ([]uuid.UUID, error) {
	ids, err := r.d.q.RevokeUserSessions(ctx, sqlcgen.RevokeUserSessionsParams{
		Now: r.d.now(), Reason: reason, UpdatedBy: biz.CreatedBy(ctx), TenantID: tenantID, UserID: userID,
		ExceptID: except,
	})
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
	out, err := r.d.q.RevokeSessions(ctx, sqlcgen.RevokeSessionsParams{
		Now: r.d.now(), Reason: reason, UpdatedBy: biz.CreatedBy(ctx), TenantID: tenantID, UserID: userID, Ids: ids,
	})
	if err != nil {
		return nil, wrap("吊销会话", err)
	}
	return out, nil
}

// DisableAppsByOwner 实现 biz.AppOwnerRepo。
func (r *RevokerRepo) DisableAppsByOwner(ctx context.Context, tenantID, ownerID uuid.UUID) ([]biz.OwnedApp, error) {
	rows, err := r.d.q.DisableAppsByOwner(ctx, sqlcgen.DisableAppsByOwnerParams{
		TenantID: tenantID, OwnerUserID: ownerID, UpdatedAt: r.d.now(), UpdatedBy: biz.CreatedBy(ctx),
	})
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
	rows, err := r.d.q.ListAppsByOwner(ctx, sqlcgen.ListAppsByOwnerParams{TenantID: tenantID, OwnerUserID: ownerID})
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
	keys, err := r.d.q.ListAccessKeyIDsByApps(ctx,
		sqlcgen.ListAccessKeyIDsByAppsParams{TenantID: tenantID, AppIds: ids})
	if err != nil {
		return nil, wrap("读取应用的访问密钥", err)
	}
	for _, k := range keys {
		i := idx[k.AppID]
		apps[i].AccessKeyIDs = append(apps[i].AccessKeyIDs, k.AccessKeyID)
	}
	return apps, nil
}
