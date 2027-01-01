package biz

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/authz"
)

// 本文件定义设备子领域（T2）的仓储与端口：设备、产品状态行、租户用量（设备数）、deviceSecret 加解密、DSL 列表与引用解析、
// 业务指标。T3～T6 复用这些端口（建设备的仓储方法、编译器），需要时只追加方法。

//go:generate mockgen -source=device_ports.go -destination=mock/mock_device.go -package=mock

// LockMode 是读取设备时的行锁模式（统一加锁顺序见第 6.1 节）。
type LockMode int

// 行锁模式。
const (
	// LockNone 不加锁（READ COMMITTED 的普通读）。
	LockNone LockMode = iota
	// LockUpdate 为 FOR UPDATE：随后修改设备行（PATCH、启停、重置密钥、删除），与成员增删、状态事件的
	// FOR KEY SHARE 串行化。
	LockUpdate
	// LockDelete 按全局 ID 顺序一并锁定可能挂载在该设备下的子设备。
	LockDelete
)

// DeviceRepo 是设备仓储（业务池）。只返回未删除的设备：不存在、已删除或属于其他租户都返回 DEVICE_NOT_FOUND（metadata
// device）。全部方法只在 Transactor 的事务内工作。
type DeviceRepo interface {
	// GetDevice 读取设备（含连接状态）；lock 为 LockUpdate 时只锁设备行。
	GetDevice(ctx context.Context, tenantID, id uuid.UUID, lock LockMode) (*Device, error)
	// InsertDevices 以一条多行 INSERT … ON CONFLICT (tenant_id, product_id, name) WHERE deleted_at IS NULL DO NOTHING
	// 写入设备与密文（devices 与 secrets 一一对应，ID、租户、产品、名称、设置与 created_by 由调用方给出），返回实际写入的
	// 设备（按输入顺序，带写入时间；同名冲突的设备不在其中）。
	InsertDevices(ctx context.Context, devices []*Device, secrets []SealedSecret) ([]*Device, error)
	// UpdateSettings 写入 d 的可修改字段（昵称、标签、位置、部门），revision + 1，返回更新后的设备（连接状态取自 d）。
	UpdateSettings(ctx context.Context, d *Device) (*Device, error)
	// SetEnabled 写入管理状态，revision + 1，返回更新后的设备（不含连接状态）。
	SetEnabled(ctx context.Context, tenantID, id uuid.UUID, enabled bool) (*Device, error)
	// UpdateSecret 覆盖密文，credential_revision + 1、revision + 1，返回更新后的设备（不含连接状态）。
	UpdateSecret(ctx context.Context, tenantID, id uuid.UUID, secret SealedSecret) (*Device, error)
	// GetSecrets 读取设备与密文（查看密钥），返回找到的设备（不保证顺序；不存在或已删除的不在其中）。
	GetSecrets(ctx context.Context, tenantID uuid.UUID, ids []uuid.UUID) ([]DeviceSecretRecord, error)
	// SoftDeleteDevice 在 LockDelete 或 LockWindowDevices 已完成的事务内删除设备：所在的未删除静态分组按 id 排序
	// FOR UPDATE → 删除成员行并把各分组的 member_count 减去对应行数 → 删除连接状态行 → 软删除（deleted_at、清空密文、
	// revision + 1）。返回删除时的设备（revision 为删除后的值，UpdatedAt 为删除时间）。
	SoftDeleteDevice(ctx context.Context, tenantID, id uuid.UUID) (*Device, error)
}

// ProductStateRepo 是产品状态行（墓碑，P-N-2）。
type ProductStateRepo interface {
	// ShareProduct 确保产品状态行存在（INSERT … ON CONFLICT DO NOTHING）并以 FOR SHARE 读取，返回是否已有墓碑。
	// 建设备、批量创建与导入的事务先调用它（第 6.1 节加锁顺序的第一步）。
	ShareProduct(ctx context.Context, tenantID, productID uuid.UUID, productKey string) (tombstoned bool, err error)
}

// UsageRepo 是租户用量（PG-46 原子计数）。必须在业务写入之后调用（第 6.1 节：用量行最后加锁）。
type UsageRepo interface {
	// AddDevices 设备数 + n（不超过 limit），超出返回 QUOTA_EXCEEDED（devices_per_tenant）并计数。
	AddDevices(ctx context.Context, tenantID uuid.UUID, n, limit int) error
	// RemoveDevices 设备数 − n；用量行缺失或减少后低于 0 返回 INTERNAL（与设备表不一致）。
	RemoveDevices(ctx context.Context, tenantID uuid.UUID, n int) error
}

// DeviceSecrets 生成与加解密 deviceSecret（data 以 pkg/crypto.RandomBase62 与 Envelope 实现，AAD 绑定
// {租户, device, secret, 设备 ID}）。加解密必须在业务事务之外调用（PG-43）。
type DeviceSecrets interface {
	// Generate 生成 32 位 base62 的 deviceSecret。
	Generate() string
	// Seal 加密 deviceSecret。
	Seal(ctx context.Context, tenantID, deviceID uuid.UUID, secret string) (SealedSecret, error)
	// Open 解密 deviceSecret。
	Open(ctx context.Context, tenantID, deviceID uuid.UUID, sealed SealedSecret) (string, error)
}

// DeviceCursor 是设备列表的键集游标：上一页最后一行的 (created_at, id)。
type DeviceCursor struct {
	CreatedAt time.Time
	ID        uuid.UUID
}

// DeviceQuery 是范围查询的条件（列表、计数，以及 T5、T6 的分页读取）。
type DeviceQuery struct {
	// Filter 为已解析引用的 DSL 条件；nil 表示不过滤。
	Filter *DeviceFilter
	// Scope 为已展开的数据范围（ScopeResolver.Resolve 的结果）。
	Scope authz.ScopeFilter
	// After 为键集游标；nil 表示从头开始。
	After *DeviceCursor
	// Ascending 为 true 时按 create_time 升序，否则降序（默认）。
	Ascending bool
	// Offset 为游标之后再跳过的条数（skip）。
	Offset int64
	// Limit 为读取的条数（通常比页大小多 1）。
	Limit int32
}

// DeviceQueryRepo 是设备的范围查询（列表与截断计数）。绑定的连接池决定语句超时：北向列表在查询池（queryTx）的事务内调用。
type DeviceQueryRepo interface {
	// ListDevices 按条件、数据范围与键集读取设备（含连接状态）。
	ListDevices(ctx context.Context, tenantID uuid.UUID, q DeviceQuery) ([]*Device, error)
	// CountDevices 统计满足条件与数据范围的设备，最多数到 limit + 1（子查询 LIMIT），返回值大于 limit 表示截断。
	CountDevices(ctx context.Context, tenantID uuid.UUID, filter *DeviceFilter, scope authz.ScopeFilter, limit int,
	) (int64, error)
}

// StoredGroup 是 DSL 的 group 字段引用的分组（device_group 中未删除的行）。
type StoredGroup struct {
	// Dynamic 为 true 表示动态分组。
	Dynamic bool
	// Filter 为动态分组保存的规范化条件；静态分组为空。
	Filter string
}

// FilterRefRepo 读取 DSL 引用的外部对象（第 5.5.2 节）：product_key 经产品状态行解析为产品 ID（墓碑产品照常查到），
// group 读取分组的类型与动态条件。在调用方所用 Transactor 的事务内工作（列表为查询池）。
type FilterRefRepo interface {
	// ProductIDs 返回 productKey → 产品 ID；没有产品状态行的 productKey 不在结果中（该产品下没有设备）。
	ProductIDs(ctx context.Context, tenantID uuid.UUID, productKeys []string) (map[string]uuid.UUID, error)
	// Groups 返回分组 ID → 分组；不存在、已删除的分组不在结果中。
	Groups(ctx context.Context, tenantID uuid.UUID, ids []uuid.UUID) (map[uuid.UUID]StoredGroup, error)
}

// 设备创建的来源（iot_device_devices_created_total 的 source）。
const (
	CreateSourceAPI    = "api"
	CreateSourceBatch  = "batch"
	CreateSourceImport = "import"
)

// 设备删除的原因（iot_device_devices_deleted_total 的 cause）。
const (
	DeleteCauseUser           = "user"
	DeleteCauseProductDeleted = "product_deleted"
)

// 密钥操作（iot_device_secret_operations_total 的 op）。
const (
	SecretOpReveal = "reveal"
	SecretOpReset  = "reset"
)

// 范围查询超时的类别（iot_device_query_timeouts_total 的 op，与 data.QueryTimeout* 相同）。
const (
	QueryTimeoutList    = "list"
	QueryTimeoutExport  = "export"
	QueryTimeoutTargets = "targets"
)

// DeviceMetrics 是设备用例的业务指标（data.DeviceMetrics 实现）。
type DeviceMetrics interface {
	// DevicesCreated 记录创建的设备数。
	DevicesCreated(source string, n int)
	// DevicesDeleted 记录删除的设备数。
	DevicesDeleted(cause string, n int)
	// SecretOperations 记录按设备计的密钥操作（提交成功之后）。
	SecretOperations(op string, n int)
	// FilterRejected 记录一次被拒的 DSL（rule 为第 5.5.4 节的规则）。
	FilterRejected(rule string)
	// QueryTimedOut 记录一次范围查询超时（op 为 list、export、targets）。
	QueryTimedOut(op string)
}
