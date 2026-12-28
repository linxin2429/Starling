// Package grant 把调用者或持久授权绑定到一次主库权限及数据范围复核。
package grant

import (
	"context"
	"errors"
	"slices"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

// 已登记的源读权限。导出附加任务权限时仍须同时检查这些权限。
const (
	Property = "data:property:read"
	Events   = "data:eventLog:read"
	Status   = "data:statusLog:read"
	State    = "data:deviceState:read"
	Device   = "device:device:read"
)

// Epochs 是授权来源的三项独立代次，持久任务不能接受撤销后的重授权。
type Epochs struct{ Tenant, Principal, Grant int64 }

// Snapshot 只保存内部身份和复核条件，不含用户令牌和应用密钥。
type Snapshot struct {
	// CanDispatch 仅限本次主库复核，不序列化为持久授权的一部分。
	CanDispatch     func() bool `json:"-"`
	TenantID, ID    uuid.UUID
	Type            principal.Type
	AccessKeyRef    string
	AppRevision     int64
	Permissions     []string
	Epochs          Epochs
	Scope           query.Scope
	UV, PV, Version int64
}

// Creator 是用于任务可见性和 SELF 校验的完整主体。
func (g Snapshot) Creator() string {
	return authz.CreatedBy(&principal.Principal{Type: g.Type, ID: g.ID.String()})
}

// Actor 只允许在一次刚完成的复核后使用。
func (g Snapshot) Actor() query.Actor { return query.Actor{TenantID: g.TenantID, Scope: g.Scope} }

// All 表示可处理本租户的完整设备集合。
func (g Snapshot) All() bool { return g.Scope.DataScope == principal.ScopeAll }

// Checker 从 IAM 主库检查请求权限和可选的原始代次，不使用本地缓存。
type Checker interface {
	Check(ctx context.Context, g Snapshot) (Snapshot, error)
}

// Service 对查询、导出及策略复用同一权限入口。
type Service struct {
	IAM        Checker
	Visibility *query.Visibility
	Observe    func(context.Context, string, string)
}

// Caller 提取通过校验的身份，冻结本次凭据的不可逆内部引用。
func Caller(ctx context.Context, permissions []string, persistent bool) (Snapshot, error) {
	actor, err := query.Caller(ctx)
	if err != nil {
		return Snapshot{}, err
	}
	p, _ := principal.From(ctx)
	id, err := idgen.Parse(p.ID)
	if err != nil || id == uuid.Nil || persistent && p.HomeTenantID != "" {
		return Snapshot{}, biz.ErrPermissionDenied
	}
	if p.Type == principal.TypeApp {
		key, err := idgen.Parse(p.AccessKeyRef)
		if err != nil || key == uuid.Nil || p.AppRevision < 1 {
			return Snapshot{}, biz.ErrPermissionDenied
		}
	}
	codes := slices.Clone(permissions)
	slices.Sort(codes)
	return Snapshot{
		TenantID: actor.TenantID, ID: id, Type: p.Type, AccessKeyRef: p.AccessKeyRef,
		AppRevision: p.AppRevision, Permissions: slices.Compact(codes),
	}, nil
}

func valid(g Snapshot) bool {
	if g.TenantID == uuid.Nil || g.ID == uuid.Nil || len(g.Permissions) == 0 {
		return false
	}
	if g.Type != principal.TypeUser && g.Type != principal.TypeApp {
		return false
	}
	if g.Version > 0 && min(g.Epochs.Tenant, g.Epochs.Principal, g.Epochs.Grant) <= 0 {
		return false
	}
	return true
}

// Check 用同一份授权的原始代次取得当前有效范围。持久化时不得回写此处返回的新代次。
func (s Service) Check(ctx context.Context, operation string, g Snapshot) (Snapshot, error) {
	if !valid(g) {
		return Snapshot{}, biz.ErrPermissionDenied
	}
	current, err := s.IAM.Check(ctx, g)
	if err == nil {
		if current.TenantID != g.TenantID || current.ID != g.ID || current.Type != g.Type ||
			!current.Scope.RequireCurrent || current.Scope.OrgTreeVersion <= 0 || min(current.UV, current.PV) <= 0 {
			err = biz.ErrUnavailable
		} else if !allowed(g, current) {
			err = biz.ErrPermissionDenied
		}
	}
	if s.Observe != nil {
		result := "allowed"
		if errors.Is(err, biz.ErrPermissionDenied) {
			result = "denied"
		} else if err != nil {
			result = "unavailable"
		}
		s.Observe(ctx, operation, result)
	}
	if err != nil {
		return Snapshot{}, err
	}
	return current, nil
}

func allowed(g, c Snapshot) bool {
	return c.Scope.DataScope >= principal.ScopeAll && c.Scope.DataScope <= principal.ScopeCustom &&
		min(c.Epochs.Tenant, c.Epochs.Principal, c.Epochs.Grant) > 0 &&
		(g.Epochs == Epochs{} || c.Epochs == g.Epochs) &&
		c.AppRevision == g.AppRevision && c.AccessKeyRef == g.AccessKeyRef
}

// WithCurrent 在组织树检查与取权限交错时，重新取一次完整的当前授权，绝不只改预期版本。
func (s Service) WithCurrent(ctx context.Context, operation string, g Snapshot, fn func(Snapshot) error) error {
	for range 2 {
		current, err := s.Check(ctx, operation, g)
		if err != nil {
			return err
		}
		err = fn(current)
		if !errorx.IsReason(err, "DEVICE_ORG_TREE_CHANGED") {
			return err
		}
	}
	return biz.ErrUnavailable
}

// Devices 复核最初固定的设备全集，任何设备不可见或更换产品时整批拒绝。
func (s Service) Devices(ctx context.Context, operation string, g Snapshot, product uuid.UUID, ids []uuid.UUID,
) (Snapshot, error) {
	if product == uuid.Nil {
		return Snapshot{}, biz.ErrDeviceNotFound
	}
	var verified Snapshot
	err := s.WithCurrent(ctx, operation, g, func(current Snapshot) error {
		_, err := s.Visibility.Current(ctx, current.Actor(), ids, product)
		if err == nil {
			verified = current
		}
		return err
	})
	return verified, err
}
