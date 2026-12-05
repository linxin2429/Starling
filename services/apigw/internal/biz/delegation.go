package biz

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
)

// 本文件实现代租户（设计第 5.4 节、SEC-51）：X-Tenant-Id 的校验与主体改写，以及后端不审计的代租户请求的审计
// （ADR-0032：记录构造与同步发布）。

// HeaderTenantID 是代租户的请求头（错误 metadata header 的取值）。
const HeaderTenantID = "X-Tenant-Id"

// methodGet 是 HTTP GET（biz 不依赖 net/http）。
const methodGet = "GET"

// 代租户审计记录的固定取值：subject audit.apigw.delegation.access 的实体段与动作段（iam-audit 要求 action 等于 subject 末段）。
const (
	DelegationAuditEntity = "delegation"
	DelegationAuditAction = "access"
)

// 审计记录列的长度上限（与 iam audit_log 的 CHECK 约束一致，超出部分截断）。
const (
	maxAuditResourceType = 128
	maxAuditResourceName = 512
)

// errTenantHeaderInvalid 是 ErrTenantHeaderInvalid 的原因标记：reason 与其他 INVALID_ARGUMENT 相同，认证结果标签据此区分 tenant_mismatch。
var errTenantHeaderInvalid = errors.New("apigw: X-Tenant-Id 不是规范的租户 ID")

// ErrTenantHeaderInvalid 表示 X-Tenant-Id 不是规范的 UUID（小写、带连字符的 36 位形式）。
var ErrTenantHeaderInvalid = errorx.InvalidArgument(errorx.ReasonInvalidArgument, "X-Tenant-Id 不是合法的租户 ID").
	WithMetadata(MetadataHeader, HeaderTenantID).WithCause(errTenantHeaderInvalid)

// ErrDelegationAuditUnavailable 表示代租户审计发布失败或 NATS 未连接（fail closed，丢弃后端响应，503）。
var ErrDelegationAuditUnavailable = errorx.Unavailable(errorx.ReasonUnavailable, "审计服务暂不可用，请稍后重试").
	WithMetadata(MetadataRetryAfterSeconds, "1")

// delegationTarget 校验 X-Tenant-Id（为空表示不代租户）：只有平台管理员用户可以携带（否则 TENANT_MISMATCH），值须为规范
// UUID（否则 INVALID_ARGUMENT，metadata header）。目标等于本人租户时不改写（delegated 为 false）。
func delegationTarget(tok UserToken, home uuid.UUID, header string) (target uuid.UUID, delegated bool, err error) {
	if header == "" {
		return uuid.Nil, false, nil
	}
	if !tok.PlatformAdmin {
		return uuid.Nil, false, ErrTenantMismatch
	}
	target, err = uuid.Parse(header)
	if err != nil || target.String() != header || target == uuid.Nil {
		return uuid.Nil, false, ErrTenantHeaderInvalid
	}
	return target, target != home, nil
}

// Delegate 返回代租户改写后的主体（设计第 5.4 节）：tid = 目标租户，htid = 本人租户，padm = true，角色为空，pv = 0，
// 数据范围 ALL（无部门），类型、ID、名称与 sid 不变。不修改 p。
func Delegate(p *principal.Principal, target uuid.UUID) *principal.Principal {
	return &principal.Principal{
		Type:          p.Type,
		ID:            p.ID,
		Name:          p.Name,
		TenantID:      target.String(),
		HomeTenantID:  p.TenantID,
		PlatformAdmin: true,
		Roles:         []string{},
		DataScope:     principal.ScopeAll,
		SessionID:     p.SessionID,
	}
}

// NeedsDelegationAudit 判断请求是否需要 apigw 写代租户审计：主体带 htid（代租户改写过）且后端不审计该方法
// （AuthRule.audit = false，ADR-0032 约定 1）。
func NeedsDelegationAudit(p *principal.Principal, route Route) bool {
	return p != nil && p.HomeTenantID != "" && !route.Audit
}

// DelegatedAccess 是一次代租户请求的结果（由传输层提取），用于构造审计记录。
type DelegatedAccess struct {
	// Principal 为代租户改写后的主体。
	Principal *principal.Principal
	// Route 为匹配到的路由。
	Route Route
	// PathParams 为路径变量（变量名 → 值）。
	PathParams map[string]string
	// Status 为写回客户端的 HTTP 状态码；ErrorReason 为失败时的错误 reason。
	Status      int
	ErrorReason string
	// RequestID、TraceID、ClientIP 为请求 ID、追踪 ID 与还原的客户端 IP。
	RequestID string
	TraceID   string
	ClientIP  string
}

// DelegationAuditor 构造并同步发布代租户审计（ADR-0032 约定 3、4）。可并发使用。
type DelegationAuditor struct {
	publisher AuditPublisher
	metrics   DelegationMetrics
	clock     clock.Clock
}

// NewDelegationAuditor 创建代租户审计用例。
func NewDelegationAuditor(publisher AuditPublisher, metrics DelegationMetrics, clk clock.Clock,
) (*DelegationAuditor, error) {
	if publisher == nil || metrics == nil || clk == nil {
		return nil, errors.New("apigw: 代租户审计需要发布器、指标与时钟")
	}
	return &DelegationAuditor{publisher: publisher, metrics: metrics, clock: clk}, nil
}

// Audit 构造审计记录并同步发布（等待 PubAck，超时由 ctx 决定）；失败计 error 并返回包装了
// ErrDelegationAuditUnavailable 的错误（调用方丢弃后端响应、返回 503）。
func (a *DelegationAuditor) Audit(ctx context.Context, acc DelegatedAccess) error {
	rec, err := a.Record(acc)
	if err == nil {
		err = a.publisher.PublishDelegationAudit(ctx, rec)
	}
	a.metrics.DelegationAudit(err == nil)
	if err != nil {
		return fmt.Errorf("%w: 发布代租户审计: %w", ErrDelegationAuditUnavailable, err)
	}
	return nil
}

// Record 构造审计记录：ID 与发生时间取同一次时钟读数（毫秒精度）；tenant_id 为目标租户，actor_tenant_id 为 htid；
// resource_type 为路由模板，resource_name 为路径变量；不记录请求体与响应体（old_value / new_value 为空）。
// 路径变量来自客户端输入，其中的非法 UTF-8 替换为 U+FFFD：proto3 string 字段要求合法 UTF-8，否则发布必然失败。
func (a *DelegationAuditor) Record(acc DelegatedAccess) (DelegationAuditRecord, error) {
	p := acc.Principal
	if p == nil || p.HomeTenantID == "" {
		return DelegationAuditRecord{}, errors.New("代租户审计需要代租户主体")
	}
	tenant, err := uuid.Parse(p.TenantID)
	if err != nil {
		return DelegationAuditRecord{}, fmt.Errorf("代租户主体的租户 %q 非法: %w", p.TenantID, err)
	}
	occur := a.clock.Now().UTC().Truncate(time.Millisecond)
	succeeded := acc.Status < 400
	rec := DelegationAuditRecord{
		ID: idgen.NewV7At(occur), OccurTime: occur, TenantID: tenant,
		ActorID: p.ID, ActorTenantID: p.HomeTenantID, SessionID: p.SessionID,
		Method: acc.Route.RPC, Permission: acc.Route.Permission, Action: DelegationAuditAction,
		ResourceType: truncateRunes(acc.Route.Template, maxAuditResourceType),
		ResourceName: truncateRunes(strings.ToValidUTF8(resourceName(acc.PathParams), "�"), maxAuditResourceName),
		Succeeded:    succeeded,
		RequestID:    acc.RequestID, TraceID: acc.TraceID, ClientIP: acc.ClientIP,
	}
	if !succeeded {
		rec.ErrorReason = acc.ErrorReason
	}
	return rec, nil
}

// resourceName 由路径变量构造资源名：只有一个变量时为其值（如 users/<id>），多个时按变量名排序写成 名=值 并以 & 连接。
func resourceName(params map[string]string) string {
	if len(params) == 1 {
		for _, v := range params {
			return v
		}
	}
	keys := slices.Sorted(maps.Keys(params))
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, k+"="+params[k])
	}
	return strings.Join(parts, "&")
}

// truncateRunes 把 s 截断到至多 n 个字符。
func truncateRunes(s string, n int) string {
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	return string([]rune(s)[:n])
}
