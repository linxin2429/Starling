package data

import (
	"database/sql/driver"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgtype"
)

// userModel 对应 iam_user（T2；表结构见迁移 20261111010200_create_org.sql）。经 database/sql 读取时 text[] 与 inet
// 以文本格式返回：password_history 用 textArray 解码，last_login_ip 读为字符串（写入时同样传字符串，由 PostgreSQL 转换）。
type userModel struct {
	PrincipalEpoch           int64      `gorm:"column:principal_epoch;default:1"`
	ID                       uuid.UUID  `gorm:"column:id;primaryKey"`
	TenantID                 uuid.UUID  `gorm:"column:tenant_id"`
	Username                 string     `gorm:"column:username"`
	DisplayName              string     `gorm:"column:display_name"`
	EmailCipher              []byte     `gorm:"column:email_cipher"`
	PhoneCipher              []byte     `gorm:"column:phone_cipher"`
	EmailHMAC                []byte     `gorm:"column:email_hmac"`
	PhoneHMAC                []byte     `gorm:"column:phone_hmac"`
	PIIKeyVersion            *int32     `gorm:"column:pii_key_version"`
	DepartmentID             *uuid.UUID `gorm:"column:department_id"`
	State                    string     `gorm:"column:state"`
	PasswordHash             string     `gorm:"column:password_hash"`
	PasswordUpdatedAt        time.Time  `gorm:"column:password_updated_at"`
	IsPasswordChangeRequired bool       `gorm:"column:is_password_change_required"`
	LockedUntil              *time.Time `gorm:"column:locked_until"`
	FailedLoginCount         int32      `gorm:"column:failed_login_count"`
	FailedLoginCountV2       *int64     `gorm:"column:failed_login_count_v2"`
	FailedWindowStart        *time.Time `gorm:"column:failed_window_start"`
	PasswordHistory          textArray  `gorm:"column:password_history"`
	AuthzVersion             int64      `gorm:"column:authz_version"`
	LastLoginAt              *time.Time `gorm:"column:last_login_at"`
	LastLoginIP              *string    `gorm:"column:last_login_ip"`
	Revision                 int64      `gorm:"column:revision"`
	CreatedAt                time.Time  `gorm:"column:created_at;autoCreateTime:false"`
	UpdatedAt                time.Time  `gorm:"column:updated_at;autoUpdateTime:false"`
	CreatedBy                string     `gorm:"column:created_by"`
	UpdatedBy                string     `gorm:"column:updated_by"`
	DeletedAt                *time.Time `gorm:"column:deleted_at"`
}

// TableName 实现 GORM 的 Tabler。
func (userModel) TableName() string { return "iam_user" }

// textArray 是 text[] 列的值。database/sql 下 pgx 以文本格式（如 {a,b}）返回数组，经 pgtype 解码；
// 写入时交给 pgx 按 text[] 编码（nil 写为空数组，与列的 NOT NULL DEFAULT '{}' 一致）。
type textArray []string

// Scan 实现 sql.Scanner。
func (a *textArray) Scan(src any) error {
	var out []string
	// pgtype.Map 会缓存计划、不可并发使用，每次解码新建（默认类型表共享，开销很小）。
	if err := pgtype.NewMap().SQLScanner(&out).Scan(src); err != nil {
		return err
	}
	*a = out
	return nil
}

// GormDataType 实现 GORM 的 GormDataTypeInterface（否则 GORM 无法从 Value 推断列类型而拒绝解析模型）。
func (textArray) GormDataType() string { return "text[]" }

// Value 实现 driver.Valuer。
func (a textArray) Value() (driver.Value, error) {
	if a == nil {
		return []string{}, nil
	}
	return []string(a), nil
}
