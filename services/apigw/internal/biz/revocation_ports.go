package biz

import (
	"context"
	"time"

	"github.com/google/uuid"
)

// 本文件定义吊销表、纪元与状态读取的端口（设计第 15 节，T2）；data 层以 Valkey 实现（state_valkey.go）。
// T3 的 AK 路径经 Guard.PrecheckTenant / Guard.CheckApp 复用同一个 StateReader 与纪元。
//go:generate mockgen -source=revocation_ports.go -destination=mock/mock_revocation.go -package=mock

// SessionRef 是用户访问令牌所属的会话（吊销条目与 uv 下限的键）。
type SessionRef struct {
	// TenantID 为令牌的本人租户（tid）。
	TenantID uuid.UUID
	// SessionID 为会话 ID（sid）。
	SessionID uuid.UUID
	// UserID 为用户 ID（sub）。
	UserID uuid.UUID
}

// StateQuery 是一次状态读取（一次 pipeline 往返，设计第 5.1、5.2 节）要读的项。封禁哈希的 _synced 总会读取。
type StateQuery struct {
	// Session 非空时读取该会话的吊销标记与该用户的 uv 下限。
	Session *SessionRef
	// Epoch 为 true 时读取吊销表纪元。
	Epoch bool
	// Tenants 为要读取封禁字段的租户（可为空，只读 _synced）。
	Tenants []uuid.UUID
}

// TenantStatus 是租户封禁条目中的状态（与 iam Tenant.State 的取值一致）。
type TenantStatus int

// 租户状态。
const (
	// TenantActive 为正常。
	TenantActive TenantStatus = 1
	// TenantDisabled 为已停用。
	TenantDisabled TenantStatus = 2
)

// TenantEntry 是封禁哈希中一个租户的条目：状态与 aggregate_version（tenant.revision）。
type TenantEntry struct {
	Status  TenantStatus
	Version int64
}

// StateSnapshot 是一次状态读取的结果。
type StateSnapshot struct {
	// SessionRevoked 表示会话已被吊销（查询带 Session 时有效）。
	SessionRevoked bool
	// MinUserVersion 为该用户的 uv 下限；没有条目时为 0（查询带 Session 时有效）。
	MinUserVersion int64
	// Epoch 为吊销表纪元；EpochPresent 为 false 表示纪元缺失（查询带 Epoch 时有效）。
	Epoch        time.Time
	EpochPresent bool
	// Synced 表示封禁哈希的 _synced 存在（表可信）。
	Synced bool
	// Tenants 为查询中租户的条目；不在表中的租户没有键。
	Tenants map[uuid.UUID]TenantEntry
}

// StateReader 以一次往返读取吊销与封禁状态（每次调用由 data 层限定 200ms）。失败返回包装了 ErrStateUnavailable 的错误。
type StateReader interface {
	ReadState(ctx context.Context, q StateQuery) (StateSnapshot, error)
}

// EpochStore 维护吊销表纪元（ADR-0031 约定 1、3、4）：值为 Valkey 的 TIME（毫秒）。
type EpochStore interface {
	// InitEpoch 在纪元缺失时以 SET NX 写入（请求路径，不等待落盘），返回当前纪元；created 表示本次写入生效。
	InitEpoch(ctx context.Context) (epoch time.Time, created bool, err error)
	// ResetEpoch 覆盖纪元并等待 WAITAOF（OnGap、DLQ 处置、运维重置），返回新纪元。
	ResetEpoch(ctx context.Context) (time.Time, error)
}

// Revocation 是一条 dom.iam.token.revoked 的内容（领域视图）。
type Revocation struct {
	// TenantID 为受影响的租户（DomainEvent.tenant_id，等于 ce-tenant）。
	TenantID uuid.UUID
	// UserID 为用户 ID。
	UserID uuid.UUID
	// SessionIDs 为被吊销的会话（RefreshAllowed 为 false 时非空）。
	SessionIDs []uuid.UUID
	// RefreshAllowed 为 true 时只提升 uv 下限，会话仍可刷新。
	RefreshAllowed bool
	// MinUserVersion 为 uv 下限（RefreshAllowed 为 true 时有效）。
	MinUserVersion int64
	// OccurTime 为事件发生时间。
	OccurTime time.Time
}

// RevocationWriter 写入吊销条目：每个会话 SET PX ttl，uv 取最大值（单键 Lua）后 SET PX ttl，最后在同一连接上 WAITAOF；
// 计数不足或任一写入失败返回错误（消费者不 ack，退避重投）。写入本身幂等。
type RevocationWriter interface {
	ApplyRevocation(ctx context.Context, r Revocation, ttl time.Duration) error
}

// RevocationMetrics 记录吊销事件与纪元写入（data.Metrics 实现）。
type RevocationMetrics interface {
	RevocationEvent(kind, result string)
	RevocationLag(seconds float64)
	EpochReset(reason string)
}
