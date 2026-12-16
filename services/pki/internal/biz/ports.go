// Package biz 定义 PKI 领域模型、设备范围、事务和签发端口。私钥不属于证书资源。
package biz

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/principal"
)

//go:generate mockgen -source=ports.go -destination=mock/mock_ports.go -package=mock

// ServiceName 是审计、事件与服务主体共用的服务名。
const ServiceName = "pki"

// Target 为设备证书的名称部分。
type Target struct {
	ProductKey, DeviceName string
}

// Identity 是通过 device 的范围检查后取得的身份。
type Identity struct {
	ID       uuid.UUID
	Disabled bool
}

// Caller 为已认证的签发或管理者。Creator 与 PG-15 一致。
type Caller struct {
	TenantID uuid.UUID
	Creator  string
	Scope    principal.DataScope
	OrgIDs   []string
}

// Certificate 是公开证书及签发时绑定的设备。签发后只有吊销字段和版本可变。
type Certificate struct {
	ID, TenantID, DeviceID, IssuerID uuid.UUID
	Target
	SerialNumber, Fingerprint string
	PEM, Chain                string
	StartTime, ExpireTime     time.Time
	CreatedAt, UpdatedAt      time.Time
	RevokedAt                 *time.Time
	Revision                  int64
}

// Binding 是连接认证所需的最小投影。
type Binding struct {
	ID, DeviceID, IssuerID uuid.UUID
	ExpireTime             time.Time
}

// CRL 是按签发者出具的完整签名吊销列表。
type CRL struct {
	DER                    []byte
	Number                 int64
	ThisUpdate, NextUpdate time.Time
}

// Query 为租户中某一可见设备或全部设备的键集分页。
type Query struct {
	TenantID, DeviceID uuid.UUID
	AfterTime          time.Time
	AfterID            uuid.UUID
	Desc               bool
	Offset             int64
	Limit              int32
}

// Request 用于 API-81 去重。摘要绑定请求、设备和操作者，不存储请求原文。
type Request struct {
	TenantID, ID    uuid.UUID
	Method, Creator string
	Digest          [32]byte
}

// Transactor 声明租户事务边界。只读列表使用可重复读快照。
type Transactor interface {
	InTx(ctx context.Context, tenant uuid.UUID, fn func(context.Context) error) error
	InSnapshot(ctx context.Context, tenant uuid.UUID, fn func(context.Context) error) error
}

// Repository 只在当前租户事务内使用，任何更新都显式限定租户。
type Repository interface {
	Get(ctx context.Context, tenant, id uuid.UUID, lock bool) (*Certificate, error)
	List(ctx context.Context, q Query) ([]Certificate, int32, error)
	Binding(ctx context.Context, tenant uuid.UUID, fingerprint string, at time.Time) (*Binding, error)
	Insert(ctx context.Context, c *Certificate, creator string) error
	Revoke(ctx context.Context, c *Certificate, actor string) error
	// Lookup 在写事务内尝试取得请求锁。竞争时返回冲突，只读预查不加锁。
	Lookup(ctx context.Context, req Request, lock bool) (uuid.UUID, error)
	Remember(ctx context.Context, req Request, id uuid.UUID) error
}

// Journal 在变更所在的事务中写入审计和吊销通知。
type Journal interface {
	Record(ctx context.Context, action string, c *Certificate) error
}

// Devices 查询发起者可见的设备。
type Devices interface {
	Resolve(ctx context.Context, caller Caller, target Target) (Identity, error)
}

// Authority 使用当前中间 CA 签发叶证书，按指定签发者出具 CRL。
type Authority interface {
	Sign(ctx context.Context, in IssueInput, at time.Time) (*Certificate, []byte, error)
	RevocationList(ctx context.Context, issuer uuid.UUID) (*CRL, error)
}

// Limiter 按租户限制签发开销。
type Limiter interface {
	Allow(ctx context.Context, tenant uuid.UUID) error
}

// Dependencies 是服务显式注入的依赖。
type Dependencies struct {
	Tx              Transactor
	Repo            Repository
	Journal         Journal
	Devices         Devices
	CA              Authority
	Limiter         Limiter
	Clock           clock.Clock
	IDs             idgen.Generator
	Pager           *pagination.Codec
	DefaultValidity time.Duration
}

// Usecase 实现租户证书管理和内部核验。
type Usecase struct{ d Dependencies }

// New 创建证书用例。
func New(d Dependencies) *Usecase { return &Usecase{d: d} }
