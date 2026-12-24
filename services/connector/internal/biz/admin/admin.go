// Package admin 实现接入会话的对象级授权、查询与管理员踢线。
package admin

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

var (
	// ErrDeviceSessionNotFound 统一表示设备不存在、不可见或没有登记会话。
	ErrDeviceSessionNotFound = errorx.NotFound("DEVICE_SESSION_NOT_FOUND", "未找到设备会话")
	// ErrUnavailable 表示可以使用原请求 ID 重试的依赖或时间预算错误。
	ErrUnavailable = errorx.Unavailable(errorx.ReasonUnavailable, "会话管理服务暂不可用")
	// ErrTimeout 表示节点没有确认，且无法证明所读的会话已经结束。
	ErrTimeout = errorx.DeadlineExceeded(errorx.ReasonTimeout, "断开结果未知，请先查询设备会话")
)

// Session 是查询及断开接口共享的注册表快照，只包含可展示的会话字段及其租户。
type Session struct {
	TenantID, DeviceID              uuid.UUID
	ProductKey, DeviceName          string
	Node, ConnectionID, MQTTVersion string
	Epoch                           int64
	ConnectTime                     time.Time
}

// Request 按租户和请求 ID 定位一次踢线。Owner 唯一标识一次占位，避免超时后误删其他请求的占位。
type Request struct {
	TenantID, DeviceID, RequestID, Owner uuid.UUID
}

// Result 是可重放的首次结果。Reason 为空表示成功，其他只允许会话不存在和结果未知。
type Result struct {
	Session Session
	Reason  string
}

// Targets 以调用方的租户和数据范围解析单个设备，隐去不可见与不存在之间的差异。
type Targets interface {
	Resolve(context.Context, uuid.UUID) (biz.Device, error)
}

// Registry 只读注册表，Lookup 必须核实会话归属。
type Registry interface {
	Lookup(context.Context, biz.Device) (Session, error)
	Alive(context.Context, string) (bool, error)
}

// Requests 负责首次请求占位及最终结果的条件写入。Start 返回空结果和空错误时由调用者执行。
// Finish 的 result 为空表示操作确定没有执行，允许重试。
type Requests interface {
	Start(ctx context.Context, request Request) (*Result, error)
	Finish(ctx context.Context, request Request, result *Result) error
}

// Auditor 同步发布两条审计记录，等待消息系统确认。
type Auditor interface {
	Requested(ctx context.Context, s Session) error
	Completed(ctx context.Context, s Session, reason string) error
}

// UseCase 组合管理操作所需的权限、存储、控制和审计端口。
type UseCase struct {
	Targets  Targets
	Registry Registry
	Requests Requests
	Audit    Auditor
	Control  biz.Controller
	Clock    clock.Clock
}

const (
	authorizationTimeout = 5 * time.Second
	executionReserve     = 3500 * time.Millisecond
	detachedTimeout      = 6 * time.Second
	operationTimeout     = 250 * time.Millisecond
	auditTimeout         = time.Second
	controlTimeout       = 2 * time.Second
)

// Get 返回当前主体可见的设备会话，不把节点临时失联视为设备离线。
func (u *UseCase) Get(ctx context.Context, id uuid.UUID) (Session, error) {
	target, err := u.authorize(ctx, id, authorizationTimeout)
	if err != nil {
		return Session{}, err
	}
	return u.lookup(ctx, target)
}

func (u *UseCase) authorize(ctx context.Context, id uuid.UUID, budget time.Duration) (biz.Device, error) {
	if budget <= 0 {
		return biz.Device{}, ErrUnavailable
	}
	ctx, cancel := context.WithTimeout(ctx, min(authorizationTimeout, budget))
	defer cancel()
	target, err := u.Targets.Resolve(ctx, id)
	if ctx.Err() != nil {
		return biz.Device{}, ErrUnavailable.WithCause(ctx.Err())
	}
	return target, err
}

func (u *UseCase) lookup(ctx context.Context, d biz.Device) (Session, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	return u.Registry.Lookup(ctx, d)
}
