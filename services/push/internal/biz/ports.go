package biz

import (
	"context"
	"log/slog"
	"time"
	"uuid"

	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
)

// Realtime 提供已获得上游确认的独立租户订阅，回调不进行网络操作。
type Realtime interface {
	Subscribe(ctx context.Context, tenantID uuid.UUID, handle func(*Update)) (TenantStream, error)
}

// TenantStream 报告该订阅因待处理超限而丢弃的累计条数。
type TenantStream interface {
	Dropped() (uint64, error)
	Close() error
}

// TokenVerifier 只返回已经校验的身份，不保留访问令牌。
type TokenVerifier interface {
	Verify(ctx context.Context, token string) (Identity, error)
}

// Permissions 对功能级权限鉴权。CurrentVersion 必须绕过缓存及在途查询。
type Permissions interface {
	Allowed(ctx context.Context, p *principal.Principal, codes []string) (map[string]bool, error)
	CurrentVersion(ctx context.Context, tenantID uuid.UUID, roles []string) (version int64, ok bool, err error)
}

// DeviceDirectory 只返回范围内存在的目标，不区分缺失与越权。
type DeviceDirectory interface {
	Visible(ctx context.Context, tenantID uuid.UUID, scope ScopeSnapshot, devices []uuid.UUID) ([]uuid.UUID, error)
}

// Signals 是消息回调到集线器的同步通知。实现只更新内存并唤醒调度，不等待远程调用。
type Signals interface {
	UpstreamDown()
	UpstreamRestored()
	TenantOverflow(tenantID uuid.UUID)
	PermissionChanged(tenantID uuid.UUID, permVersion, orgTreeVersion int64)
	PermissionReset()
	SessionsRevoked(tenantID, userID uuid.UUID, sessionIDs []uuid.UUID)
	UserVersionRaised(tenantID, userID uuid.UUID, minVersion int64)
	TenantDisabled(tenantID uuid.UUID, changeTime time.Time)
}

// Transport 只允许一个写协程，协议级 ping 可与写协程并发。
type Transport interface {
	Write(ctx context.Context, frame Frame) error
	Ping(ctx context.Context) error
	Close(code int, reason string)
}

// Metrics 记录有界标签的业务指标，delta 表示增量。
type Metrics interface {
	Connection(transport string, delta int)
	State(state string, delta int)
	Handshake(transport, result string, took time.Duration, origin trace.SpanContext)
	Closed(reason string)
	Subscriptions(devices, tenants int)
	Queued(delta int64)
	Dropped(reason string, count uint64)
	Notice(cause string)
	Delivery(kind string, elapsed time.Duration, origin trace.SpanContext)
	UpdateAge(kind string, age time.Duration, origin trace.SpanContext)
	UpdateDropped(kind, reason string)
	Resolve(ctx context.Context, trigger string, elapsed time.Duration, err error)
	Revocations(count, evicted int)
}

// Dependencies 由服务装配层提供，Logger 用于诊断，Access 记录不采样的访问日志。
type Dependencies struct {
	Clock          clock.Clock
	IDs            idgen.Generator
	Tokens         TokenVerifier
	Permissions    Permissions
	Devices        DeviceDirectory
	Realtime       Realtime
	Metrics        Metrics
	Logger, Access *slog.Logger
	Tracer         trace.Tracer
}
