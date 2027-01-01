package data

import (
	"time"

	"github.com/google/uuid"
)

// 设备的模型（表结构见迁移 20261207010100_create_device.sql）。tags 是 jsonb（键值都是字符串的 JSON 对象），以 string 读写。

// deviceColumns 是 device 读取与 RETURNING 的列：不含 secret_cipher / key_version（只有密钥相关的方法读写密文）与 deleted_at。
var deviceBaseColumns = []string{
	"id", "tenant_id", "product_id", "product_key", "name", "display_name", "enabled", "activate_time",
	"credential_revision", "tags", "org_id", "longitude", "latitude", "altitude", "coordinate_system", "revision",
	"created_at", "updated_at", "created_by", "updated_by",
}

var deviceColumns = append(deviceBaseColumns, "gateway_id", "gateway_changed_at", "topology_request_at")

// deviceInsertColumns 是写入新设备的列。
var deviceInsertColumns = append([]string{"secret_cipher", "key_version"}, deviceColumns...)

// deviceModel 对应 device。
type deviceModel struct {
	ID                 uuid.UUID  `gorm:"column:id;primaryKey"`
	TenantID           uuid.UUID  `gorm:"column:tenant_id"`
	ProductID          uuid.UUID  `gorm:"column:product_id"`
	ProductKey         string     `gorm:"column:product_key"`
	Name               string     `gorm:"column:name"`
	DisplayName        string     `gorm:"column:display_name"`
	Enabled            bool       `gorm:"column:enabled"`
	ActivateTime       *time.Time `gorm:"column:activate_time"`
	CreateSource       string     `gorm:"column:create_source;default:platform"`
	RegisteredAt       *time.Time `gorm:"column:registered_at"`
	SecretCipher       []byte     `gorm:"column:secret_cipher"`
	KeyVersion         *int32     `gorm:"column:key_version"`
	CredentialRevision int64      `gorm:"column:credential_revision"`
	Tags               string     `gorm:"column:tags"`
	OrgID              *uuid.UUID `gorm:"column:org_id"`
	Longitude          *float64   `gorm:"column:longitude"`
	Latitude           *float64   `gorm:"column:latitude"`
	Altitude           *float64   `gorm:"column:altitude"`
	CoordinateSystem   *string    `gorm:"column:coordinate_system"`
	Revision           int64      `gorm:"column:revision"`
	DeletedAt          *time.Time `gorm:"column:deleted_at"`
	CreatedAt          time.Time  `gorm:"column:created_at;autoCreateTime:false"`
	UpdatedAt          time.Time  `gorm:"column:updated_at;autoUpdateTime:false"`
	CreatedBy          string     `gorm:"column:created_by"`
	UpdatedBy          string     `gorm:"column:updated_by"`
	GatewayID          *uuid.UUID `gorm:"column:gateway_id"`
	GatewayChangedAt   *time.Time `gorm:"column:gateway_changed_at"`
	TopologyRequestAt  *time.Time `gorm:"column:topology_request_at"`
}

// TableName 实现 GORM 的 Tabler。
func (deviceModel) TableName() string { return "device" }
