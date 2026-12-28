package biz

import (
	"context"
	"fmt"

	"github.com/google/uuid"
)

// 本文件是三类版本的递增（设计文档第 5.3 节）与令牌失效、负责人应用联动的编排（T1 共享写端口）。
// 全部方法必须在调用方的 Transactor.InTx 事务内调用，并遵守全局锁顺序：
// tenant_setting → tenant（若涉及）→ 被引用的 role / department → iam_user → session → app / app_access_key。
// 登录、过期改密与刷新仅对 tenant 加 FOR SHARE，读取 tenant_setting 时不加锁。

// TenantSetting 是 tenant_setting 的版本部分。
type TenantSetting struct {
	TenantID       uuid.UUID
	PermVersion    int64
	OrgTreeVersion int64
	CatalogVersion int
	GrantEpoch     int64
}

// VersionRepo 是版本仓储（data 实现）。
type VersionRepo interface {
	// AdvanceEpochs 递增共享或主体授权代次。EpochOwner 在用户之后按应用 ID 顺序锁定关联行。
	AdvanceEpochs(ctx context.Context, tenantID uuid.UUID, kind EpochKind, id uuid.UUID) ([]EpochStep, error)
	// LockTenantSetting 对租户设置行 FOR UPDATE（租户级串行的第一步）；不存在时返回 ErrTenantNotFound。
	LockTenantSetting(ctx context.Context, tenantID uuid.UUID) (*TenantSetting, error)
	// GetTenantSetting 读取（不加锁）。
	GetTenantSetting(ctx context.Context, tenantID uuid.UUID) (*TenantSetting, error)
	// BumpPermVersion 递增租户权限版本，返回递增后的设置。
	BumpPermVersion(ctx context.Context, tenantID uuid.UUID) (*TenantSetting, error)
	// BumpOrgTreeVersion 递增部门树版本，返回递增后的设置。
	BumpOrgTreeVersion(ctx context.Context, tenantID uuid.UUID) (*TenantSetting, error)
	// BumpUserAuthzVersion 递增用户授权版本，返回新值；用户不存在（含已删除）时返回 ErrUserNotFound。
	BumpUserAuthzVersion(ctx context.Context, tenantID, userID uuid.UUID) (int64, error)
}

// SessionRevokeRepo 是会话吊销仓储（data 实现，UPDATE … RETURNING）。
type SessionRevokeRepo interface {
	// RevokeUserSessions 吊销用户全部有效会话（except 非零时排除该会话），返回被吊销的会话 ID。
	RevokeUserSessions(ctx context.Context, tenantID, userID uuid.UUID, reason string, except uuid.UUID,
	) ([]uuid.UUID, error)
	// RevokeSessions 吊销用户的指定会话中仍有效的部分，返回实际被吊销的会话 ID。
	RevokeSessions(ctx context.Context, tenantID, userID uuid.UUID, ids []uuid.UUID, reason string) ([]uuid.UUID, error)
}

// OwnedApp 是某用户负责的应用及其访问密钥。
type OwnedApp struct {
	AppID        uuid.UUID
	DisplayName  string
	AccessKeyIDs []string
	// Disabled 为 true 表示本次调用把它从 active 改为 disabled。
	Disabled bool
	// Before 与 After 为 DisableAppsByOwner 禁用前后的应用（含角色），供级联审计记录前后值；ListAppsByOwner 不填。
	Before, After *AppView
}

// AppOwnerRepo 是按负责人联动应用的仓储（data 实现）。
type AppOwnerRepo interface {
	// DisableAppsByOwner 把负责人的全部有效应用改为禁用，返回被禁用的应用（含访问密钥）。
	DisableAppsByOwner(ctx context.Context, tenantID, ownerID uuid.UUID) ([]OwnedApp, error)
	// ListAppsByOwner 返回负责人的全部应用（含访问密钥）。
	ListAppsByOwner(ctx context.Context, tenantID, ownerID uuid.UUID) ([]OwnedApp, error)
}

// VersionMetrics 记录版本递增与会话吊销（data.Metrics 实现）。
type VersionMetrics interface {
	VersionBumped(version, reason string)
	SessionsRevoked(reason string, n int)
}

// maxSessionsPerEvent 是单条 token.revoked 事件携带的会话数上限（超出时拆成多条）。
const maxSessionsPerEvent = 100

// Versions 编排版本递增、令牌失效与负责人应用联动，并发布对应事件。
type Versions struct {
	repo     VersionRepo
	sessions SessionRevokeRepo
	apps     AppOwnerRepo
	events   EventPublisher
	metrics  VersionMetrics
}

// NewVersions 创建版本编排。
func NewVersions(repo VersionRepo, sessions SessionRevokeRepo, apps AppOwnerRepo, events EventPublisher,
	metrics VersionMetrics,
) *Versions {
	if metrics == nil {
		metrics = noopMetrics{}
	}
	return &Versions{repo: repo, sessions: sessions, apps: apps, events: events, metrics: metrics}
}

// LockTenant 对租户设置行加锁（租户级串行，必须是事务内第一把锁）。
func (v *Versions) LockTenant(ctx context.Context, tenantID uuid.UUID) (*TenantSetting, error) {
	return v.repo.LockTenantSetting(ctx, tenantID)
}

// BumpPerm 递增租户权限版本并发布 permission.changed（调用方须已 LockTenant）。
func (v *Versions) BumpPerm(ctx context.Context, tenantID uuid.UUID, reason PermissionChangeReason,
	roleCodes []string,
) (*TenantSetting, error) {
	s, err := v.repo.BumpPermVersion(ctx, tenantID)
	if err != nil {
		return nil, fmt.Errorf("递增权限版本: %w", err)
	}
	if err := v.publishPermission(ctx, s, reason, roleCodes); err != nil {
		return nil, err
	}
	v.metrics.VersionBumped("perm", reason.String())
	return s, nil
}

// BumpOrgTree 递增部门树版本并发布 permission.changed（调用方须已 LockTenant）。
func (v *Versions) BumpOrgTree(ctx context.Context, tenantID uuid.UUID) (*TenantSetting, error) {
	s, err := v.repo.BumpOrgTreeVersion(ctx, tenantID)
	if err != nil {
		return nil, fmt.Errorf("递增部门树版本: %w", err)
	}
	if err := v.publishPermission(ctx, s, PermReasonDepartmentTreeChanged, nil); err != nil {
		return nil, err
	}
	v.metrics.VersionBumped("org_tree", PermReasonDepartmentTreeChanged.String())
	return s, nil
}

func (v *Versions) publishPermission(ctx context.Context, s *TenantSetting, reason PermissionChangeReason,
	roleCodes []string,
) error {
	return v.events.Publish(ctx, Event{
		TenantID: s.TenantID, AggregateID: s.TenantID.String(),
		Payload: PermissionChanged{
			PermVersion: s.PermVersion, OrgTreeVersion: s.OrgTreeVersion, Reason: reason, RoleCodes: roleCodes,
		},
	})
}

// BumpUser 递增用户授权版本并发布 token.revoked（refresh_allowed = true，min_user_version = 新版本）：
// 该用户已签发的令牌需刷新，会话仍有效。reason 为 RevokeUserRolesChanged 或 RevokeUserDepartmentChanged。
func (v *Versions) BumpUser(ctx context.Context, tenantID, userID uuid.UUID, reason TokenRevokeReason) (int64, error) {
	ver, err := v.repo.BumpUserAuthzVersion(ctx, tenantID, userID)
	if err != nil {
		return 0, err
	}
	err = v.events.Publish(ctx, Event{
		TenantID: tenantID, AggregateID: userID.String(),
		Payload: TokenRevoked{UserID: userID, Reason: reason, RefreshAllowed: true, MinUserVersion: ver},
	})
	if err != nil {
		return 0, err
	}
	v.metrics.VersionBumped("user", reason.String())
	return ver, nil
}

// RevokeUserSessions 吊销用户的全部有效会话（except 非零时保留该会话）并发布 token.revoked（refresh_allowed = false）。
// 调用方须已按锁顺序更新过 iam_user 行（禁用、删除、改密等）。返回被吊销的会话 ID。
func (v *Versions) RevokeUserSessions(ctx context.Context, tenantID, userID uuid.UUID, reason TokenRevokeReason,
	except uuid.UUID,
) ([]uuid.UUID, error) {
	ids, err := v.sessions.RevokeUserSessions(ctx, tenantID, userID, reason.String(), except)
	if err != nil {
		return nil, fmt.Errorf("吊销会话: %w", err)
	}
	return ids, v.publishRevoked(ctx, tenantID, userID, ids, reason)
}

// RevokeSessions 吊销用户的指定会话并发布 token.revoked；返回实际被吊销的会话 ID（已结束的会话被忽略）。
func (v *Versions) RevokeSessions(ctx context.Context, tenantID, userID uuid.UUID, ids []uuid.UUID,
	reason TokenRevokeReason,
) ([]uuid.UUID, error) {
	revoked, err := v.sessions.RevokeSessions(ctx, tenantID, userID, ids, reason.String())
	if err != nil {
		return nil, fmt.Errorf("吊销会话: %w", err)
	}
	return revoked, v.publishRevoked(ctx, tenantID, userID, revoked, reason)
}

// PublishSessionsRevoked 为已在其他语句中吊销的会话发布 token.revoked（如刷新时检测到重放）。
func (v *Versions) PublishSessionsRevoked(ctx context.Context, tenantID, userID uuid.UUID, ids []uuid.UUID,
	reason TokenRevokeReason,
) error {
	return v.publishRevoked(ctx, tenantID, userID, ids, reason)
}

func (v *Versions) publishRevoked(ctx context.Context, tenantID, userID uuid.UUID, ids []uuid.UUID,
	reason TokenRevokeReason,
) error {
	for start := 0; start < len(ids); start += maxSessionsPerEvent {
		chunk := ids[start:min(start+maxSessionsPerEvent, len(ids))]
		err := v.events.Publish(ctx, Event{
			TenantID: tenantID, AggregateID: userID.String(),
			Payload: TokenRevoked{UserID: userID, SessionIDs: chunk, Reason: reason},
		})
		if err != nil {
			return err
		}
	}
	if len(ids) > 0 {
		v.metrics.SessionsRevoked(reason.String(), len(ids))
	}
	return nil
}

// DisableOwnedApps 禁用负责人的全部有效应用（负责人被禁用或删除时），为每个被禁用的应用发布 app.changed（CHANGE_DISABLED）。
// 返回被禁用的应用，供调用方逐个记审计（级联变更每个资源一条，ADR-0028）。
func (v *Versions) DisableOwnedApps(ctx context.Context, tenantID, ownerID uuid.UUID) ([]OwnedApp, error) {
	apps, err := v.apps.DisableAppsByOwner(ctx, tenantID, ownerID)
	if err != nil {
		return nil, fmt.Errorf("禁用负责人的应用: %w", err)
	}
	for _, a := range apps {
		if err := v.publishApp(ctx, tenantID, a, AppDisabled); err != nil {
			return nil, err
		}
	}
	return apps, nil
}

// TouchOwnedApps 为负责人的全部应用发布 app.changed（CHANGE_UPDATED）：负责人部门变化后应用的数据范围随之变化，
// apigw 需使 AK 缓存失效。
func (v *Versions) TouchOwnedApps(ctx context.Context, tenantID, ownerID uuid.UUID) error {
	apps, err := v.apps.ListAppsByOwner(ctx, tenantID, ownerID)
	if err != nil {
		return fmt.Errorf("读取负责人的应用: %w", err)
	}
	for _, a := range apps {
		if err := v.publishApp(ctx, tenantID, a, AppUpdated); err != nil {
			return err
		}
	}
	return nil
}

func (v *Versions) publishApp(ctx context.Context, tenantID uuid.UUID, a OwnedApp, change AppChange) error {
	return v.events.Publish(ctx, Event{
		TenantID: tenantID, AggregateID: a.AppID.String(),
		Payload: AppChanged{AppID: a.AppID, AccessKeyIDs: a.AccessKeyIDs, Change: change},
	})
}
