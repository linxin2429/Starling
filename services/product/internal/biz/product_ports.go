package biz

import (
	"context"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/listing"
)

// 本文件定义产品子领域（T2）的仓储与端口；租户用量端口也在这里（T3 的发布与草稿编辑同样使用）。

//go:generate mockgen -source=product_ports.go -destination=mock/mock_product.go -package=mock

// LockMode 是读取时的行锁模式（统一加锁顺序见设计 D6）。
type LockMode int

// 行锁模式。
const (
	// LockNone 不加锁（READ COMMITTED 的普通读）。
	LockNone LockMode = iota
	// LockShare 为 FOR SHARE：只读复核且不修改该行（复制产品时的源产品）。
	LockShare
	// LockUpdate 为 FOR UPDATE：随后修改该行，或以它串行化子资源的写入（一切产品写事务先锁产品行）。
	LockUpdate
)

// ProductRepo 是产品仓储。只返回未删除的产品：不存在、已删除或属于其他租户都返回 ErrProductNotFound（BOLA）。
// 全部方法只在 Transactor 的事务内工作。
type ProductRepo interface {
	// GetProduct 读取产品。
	GetProduct(ctx context.Context, tenantID, id uuid.UUID, lock LockMode) (*Product, error)
	// ListProducts 按过滤、排序与分页列出产品。
	ListProducts(ctx context.Context, tenantID uuid.UUID, q listing.Query) ([]*Product, error)
	// CountProducts 统计满足过滤条件的产品数。
	CountProducts(ctx context.Context, tenantID uuid.UUID, filter []listing.FilterCondition) (int64, error)
	// InsertProduct 写入新产品（p.ProductKey 已由 RouteRepo.AllocateKey 分配）与密钥密文，返回带时间与操作者的产品。
	InsertProduct(ctx context.Context, p *Product, secret SealedSecret) (*Product, error)
	// UpdateProduct 写入 p 的可变字段（显示名、描述、配置、状态与发布时间），revision + 1，返回更新后的产品。
	UpdateProduct(ctx context.Context, p *Product) (*Product, error)
	// GetSecret 读取产品密钥的密文。
	GetSecret(ctx context.Context, tenantID, id uuid.UUID) (SealedSecret, error)
	// UpdateSecret 覆盖产品密钥的密文，revision + 1，返回更新后的产品。
	UpdateSecret(ctx context.Context, tenantID, id uuid.UUID, secret SealedSecret) (*Product, error)
	// SoftDeleteProduct 软删除产品（deleted_at）并 revision + 1，返回删除时的产品（revision 为删除后的值）。
	SoftDeleteProduct(ctx context.Context, tenantID, id uuid.UUID) (*Product, error)
}

// RouteRepo 是 productKey 路由表（平台级路由表，ADR-0034）的写入端。
type RouteRepo interface {
	// AllocateKey 生成 productKey 并以 INSERT … ON CONFLICT (product_key) DO NOTHING 写入路由行；键已被占用时
	// 在同一事务内重新生成（最多 3 次，冲突计数），仍冲突返回 INTERNAL。
	AllocateKey(ctx context.Context, tenantID, productID uuid.UUID) (string, error)
	// TombstoneRoute 给产品的路由行写入墓碑（不可撤销，键永不复用）。
	TombstoneRoute(ctx context.Context, tenantID, productID uuid.UUID) error
}

// ProductInitRepo 在创建 / 复制产品的事务内初始化物模型草稿、发布台账与 Topic 类（T3、T4 只负责之后的编辑与发布）。
type ProductInitRepo interface {
	// InitThingModel 以规范文档 doc 写入草稿（base_version 0），并写入空台账。
	InitThingModel(ctx context.Context, tenantID, productID uuid.UUID, doc ThingModelDoc) error
	// CopyFromProduct 把源产品的草稿字节原样复制为新产品的草稿（base_version 0），写入空台账，并复制源产品的 Topic 类；
	// 返回草稿的字节数（计入 tsl_bytes）。
	CopyFromProduct(ctx context.Context, tenantID, sourceID, productID uuid.UUID) (draftBytes int64, err error)
}

// UsageRepo 是租户用量（配额计数，PG-46）。必须在业务写入之后调用（D6：用量行最后加锁）。
type UsageRepo interface {
	// AddProduct 产品数 + 1（不超过 quota.ProductsPerTenant），再 tsl_bytes + tslBytes（不超过 quota.TSLBytesPerTenant）；
	// 哪一条条件更新没有返回行就以哪一项返回 QUOTA_EXCEEDED。
	AddProduct(ctx context.Context, tenantID uuid.UUID, tslBytes int64, quota Quota) error
	// RemoveProduct 产品数 − 1（tsl_bytes 由 P4 删除 saga 退还）。
	RemoveProduct(ctx context.Context, tenantID uuid.UUID) error
	// AdjustTSLBytes 按 delta 调整 tsl_bytes：增加时不超过 limit，超出返回 QUOTA_EXCEEDED（tsl_bytes_per_tenant）；
	// 减少时不设上限，但用量行缺失或减少后低于 0 说明用量与物模型存储不一致，返回 INTERNAL。
	AdjustTSLBytes(ctx context.Context, tenantID uuid.UUID, delta, limit int64) error
}

// ProductSecrets 生成与加解密 productSecret（data 以 crypto/rand 与 pkg/crypto.Envelope 实现，AAD 绑定
// {租户, product, secret, 产品 ID}）。加解密必须在业务事务之外调用（PG-43）。
type ProductSecrets interface {
	// Generate 生成 32 位 base62 的 productSecret。
	Generate() string
	// Seal 加密 productSecret。
	Seal(ctx context.Context, tenantID, productID uuid.UUID, secret string) (SealedSecret, error)
	// Open 解密 productSecret。
	Open(ctx context.Context, tenantID, productID uuid.UUID, sealed SealedSecret) (string, error)
}

// DeviceCounter 返回产品下的设备数（删除产品前检查，D13）。仓库中尚无 device 服务时实现为「平台中不存在设备」；
// device 首个实现任务替换为 device 内部接口的客户端（不可达时返回 UNAVAILABLE，不放行）。
type DeviceCounter interface {
	CountProductDevices(ctx context.Context, tenantID, productID uuid.UUID) (int64, error)
}

// ProductMetrics 是产品用例的业务指标（data.Metrics 实现）。
type ProductMetrics interface {
	// SecretOperation 记录一次成功的密钥查看（reveal）或重置（reset）。
	SecretOperation(op string)
}
