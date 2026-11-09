package iamclient

import (
	"context"

	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/pkg/mq"
)

// iam 缓存失效广播的 subject 与 ce-type（messaging-nats.md 第 9 节、iam 设计第 10 节）。
const (
	SubjectPermissionChanged = "dom.iam.permission.changed"
	TypePermissionChanged    = "iot.iam.permission.changed.v1"
	SubjectAppChanged        = "dom.iam.app.changed"
	TypeAppChanged           = "iot.iam.app.changed.v1"
	// DefaultMaxVersionJump 是权限版本单次跳变的默认上限，超出只清缓存、不提升版本（ADR-0026）。
	DefaultMaxVersionJump = 1000
)

// VersionObserver 接收租户权限版本（*authz.Authorizer 实现）。
type VersionObserver interface {
	ObserveVersionBounded(tenantID string, version, maxJump int64) bool
	Purge()
}

// PermissionHandler 处理 dom.iam.permission.changed：perm_version 变大时经 ObserveVersionBounded 提升
// 鉴权器的版本（旧令牌随即被判陈旧），org_tree_version 变大时清除部门展开缓存。expander 可为 nil。
type PermissionHandler struct {
	authz    VersionObserver
	expander *OrgExpander
	maxJump  int64
}

var _ Handler = (*PermissionHandler)(nil)

// NewPermissionHandler 创建权限变更处理器；maxJump ≤ 0 时取 DefaultMaxVersionJump。
func NewPermissionHandler(az VersionObserver, expander *OrgExpander, maxJump int64) *PermissionHandler {
	if maxJump <= 0 {
		maxJump = DefaultMaxVersionJump
	}
	return &PermissionHandler{authz: az, expander: expander, maxJump: maxJump}
}

// Subject 实现 Handler。
func (h *PermissionHandler) Subject() string { return SubjectPermissionChanged }

// Handle 实现 Handler。
func (h *PermissionHandler) Handle(_ context.Context, m *mq.Message) error {
	var p iamv1.PermissionChangedPayload
	ev, err := decodeDomainEvent(m, TypePermissionChanged, &p)
	if err != nil {
		return err
	}
	tenant := ev.GetTenantId()
	applied := h.authz != nil && h.authz.ObserveVersionBounded(tenant, p.GetPermVersion(), h.maxJump)
	if h.expander != nil && h.expander.ObserveOrgTreeVersion(tenant, p.GetOrgTreeVersion()) {
		applied = true
	}
	if !applied {
		return errIgnored
	}
	return nil
}

// Reset 实现 Handler：清空鉴权器与部门展开缓存。
func (h *PermissionHandler) Reset() {
	if h.authz != nil {
		h.authz.Purge()
	}
	if h.expander != nil {
		h.expander.Purge()
	}
}

// AccessKeyCache 是调用方（apigw）的 AK 进程内缓存。
type AccessKeyCache interface {
	// InvalidateAccessKeys 使租户内的指定 AK 失效。
	InvalidateAccessKeys(tenantID string, accessKeyIDs []string)
	// InvalidateTenant 使租户的全部 AK 失效（租户关闭 open_api）。
	InvalidateTenant(tenantID string)
	// Purge 清空全部 AK 缓存。
	Purge()
}

// AppChangedHandler 处理 dom.iam.app.changed：使 AK 缓存失效（MQ-19 第二项受控例外）。
type AppChangedHandler struct {
	cache AccessKeyCache
}

var _ Handler = (*AppChangedHandler)(nil)

// NewAppChangedHandler 创建应用变更处理器。
func NewAppChangedHandler(cache AccessKeyCache) *AppChangedHandler {
	return &AppChangedHandler{cache: cache}
}

// Subject 实现 Handler。
func (h *AppChangedHandler) Subject() string { return SubjectAppChanged }

// Handle 实现 Handler：app_id 为空或租户关闭 open_api 时使该租户全部 AK 失效。
func (h *AppChangedHandler) Handle(_ context.Context, m *mq.Message) error {
	var p iamv1.AppChangedPayload
	ev, err := decodeDomainEvent(m, TypeAppChanged, &p)
	if err != nil {
		return err
	}
	if p.GetAppId() == "" || p.GetChange() == iamv1.AppChangedPayload_CHANGE_TENANT_APPS_DISABLED {
		h.cache.InvalidateTenant(ev.GetTenantId())
		return nil
	}
	if len(p.GetAccessKeyIds()) == 0 {
		return errIgnored
	}
	h.cache.InvalidateAccessKeys(ev.GetTenantId(), p.GetAccessKeyIds())
	return nil
}

// Reset 实现 Handler：清空全部 AK 缓存。
func (h *AppChangedHandler) Reset() { h.cache.Purge() }
