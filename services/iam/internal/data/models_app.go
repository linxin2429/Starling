package data

import (
	"time"

	"github.com/google/uuid"
)

// 应用与访问密钥的模型（T5；表结构见迁移 20261111010500_create_app.sql）。ip_allowlist 是 cidr[]：经 database/sql
// 读取时数组以文本格式返回，与 text[] 一样用 textArray 解码（元素为 CIDR 文本，由 appFromModel 解析）；写入时传
// 字符串数组，pgx 二进制编码失败后回退为文本格式，由 PostgreSQL 转换为 cidr[]（data 集成测试守护）。

// appColumns 是 app 的全部列（读取、写入与 RETURNING 共用，禁止 SELECT * / RETURNING *）。
var appColumns = []string{
	"id", "tenant_id", "display_name", "description", "state", "scopes", "ip_allowlist",
	"rate_limit_rps", "rate_limit_burst", "owner_user_id", "revision", "created_at", "updated_at", "created_by",
	"updated_by",
}

// accessKeyColumns 是 app_access_key 读取与 RETURNING 的列；不含 secret_cipher：只有 GetAccessKeyByAKID 与写入涉及密文。
var accessKeyColumns = []string{
	"id", "tenant_id", "app_id", "access_key_id", "key_version", "expire_at",
	"created_at", "updated_at", "created_by", "updated_by",
}

// appModel 对应 app。
type appModel struct {
	PrincipalEpoch int64     `gorm:"column:principal_epoch;default:1"`
	ID             uuid.UUID `gorm:"column:id;primaryKey"`
	TenantID       uuid.UUID `gorm:"column:tenant_id"`
	DisplayName    string    `gorm:"column:display_name"`
	Description    string    `gorm:"column:description"`
	State          string    `gorm:"column:state"`
	Scopes         textArray `gorm:"column:scopes"`
	// IPAllowlist 为 cidr[] 的文本元素。
	IPAllowlist    textArray `gorm:"column:ip_allowlist"`
	RateLimitRPS   *int32    `gorm:"column:rate_limit_rps"`
	RateLimitBurst *int32    `gorm:"column:rate_limit_burst"`
	OwnerUserID    uuid.UUID `gorm:"column:owner_user_id"`
	Revision       int64     `gorm:"column:revision"`
	CreatedAt      time.Time `gorm:"column:created_at;autoCreateTime:false"`
	UpdatedAt      time.Time `gorm:"column:updated_at;autoUpdateTime:false"`
	CreatedBy      string    `gorm:"column:created_by"`
	UpdatedBy      string    `gorm:"column:updated_by"`
}

// TableName 实现 GORM 的 Tabler。
func (appModel) TableName() string { return "app" }

// accessKeyModel 对应 app_access_key。
type accessKeyModel struct {
	ID           uuid.UUID  `gorm:"column:id;primaryKey"`
	TenantID     uuid.UUID  `gorm:"column:tenant_id"`
	AppID        uuid.UUID  `gorm:"column:app_id"`
	AccessKeyID  string     `gorm:"column:access_key_id"`
	SecretCipher []byte     `gorm:"column:secret_cipher"`
	KeyVersion   int32      `gorm:"column:key_version"`
	ExpireAt     *time.Time `gorm:"column:expire_at"`
	CreatedAt    time.Time  `gorm:"column:created_at;autoCreateTime:false"`
	UpdatedAt    time.Time  `gorm:"column:updated_at;autoUpdateTime:false"`
	CreatedBy    string     `gorm:"column:created_by"`
	UpdatedBy    string     `gorm:"column:updated_by"`
}

// TableName 实现 GORM 的 Tabler。
func (accessKeyModel) TableName() string { return "app_access_key" }
