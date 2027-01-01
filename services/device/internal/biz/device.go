package biz

import (
	"maps"
	"time"

	"github.com/google/uuid"
)

// 设备的领域模型（设计第 5.1～5.4 节）。规则见 device_rules.go，用例见 device_usecase.go、device_secret.go、device_list.go。

// DeviceResourceType 是设备的资源类型（审计 resource_type）。
const DeviceResourceType = "device.iot/Device"

// DeviceCollection 是设备资源名的集合段（devices/{device}）。
const DeviceCollection = "devices"

// DeviceResourceName 返回设备资源名 devices/{id}。
func DeviceResourceName(id uuid.UUID) string { return DeviceCollection + "/" + id.String() }

// 审计实体（subject audit.device.device.<action>，D17）。
const auditEntityDevice = "device"

// UpdateDevice 可更新的字段（update_mask 的顶层路径，第 9.3 节）。
const (
	FieldDisplayName = "display_name"
	FieldTags        = "tags"
	FieldLocation    = "location"
	FieldDepartment  = "department"
)

// DeviceUpdatableFields 是 UpdateDevice 可更新的全部字段（"*" 全量替换的范围）。
var DeviceUpdatableFields = []string{FieldDisplayName, FieldTags, FieldLocation, FieldDepartment}

// CoordinateSystem 是位置的坐标系（取值即 device.coordinate_system 列的存储值）。
type CoordinateSystem string

// 坐标系（未指定按 WGS-84）。
const (
	CoordWGS84 CoordinateSystem = "wgs84"
	CoordGCJ02 CoordinateSystem = "gcj02"
	CoordBD09  CoordinateSystem = "bd09"
)

// Location 是设备的静态安装位置（按调用方给出的坐标系原样存储，D11）。
type Location struct {
	// Longitude 为经度 [-180, 180]。
	Longitude float64
	// Latitude 为纬度 [-90, 90]。
	Latitude float64
	// Altitude 为海拔（米）[-11000, 100000]。
	Altitude float64
	// CoordinateSystem 为坐标系。
	CoordinateSystem CoordinateSystem
}

// Connectivity 是连接状态的原始值（device_connectivity，由 device-status 写入）。
type Connectivity struct {
	// State 为连接状态。
	State ConnState
	// Epoch 为最近一次连接状态对应的会话序号，用于与实时推送比较新旧。
	Epoch int64
	// ChangeTime 为最近一次状态变化的事件时间。
	ChangeTime time.Time
	// Reason 为最近一次变化的原因。
	Reason string
	// Protocol 为最近一次连接使用的接入协议。
	Protocol string
}

// DeviceSettings 是设备可由用户修改的字段（UpdateDevice 的掩码作用于它）。
type DeviceSettings struct {
	// DisplayName 为昵称，空串表示未设置。
	DisplayName string
	// Tags 为用户标签（nil 与空表示没有标签）。
	Tags map[string]string
	// Location 为安装位置；nil 表示未设置。
	Location *Location
	// OrgID 为所属部门；uuid.Nil 表示未指定（D9）。
	OrgID uuid.UUID
}

// Device 是租户内某个产品下的设备。密钥不在领域对象中：密文只经 DeviceRepo 的密钥方法读写（D3）。
type Device struct {
	ID         uuid.UUID
	TenantID   uuid.UUID
	ProductID  uuid.UUID
	ProductKey string
	// Name 为 deviceName，创建后不可修改。
	Name string
	DeviceSettings
	// Enabled 为管理状态。
	Enabled bool
	// ActivateTime 为激活时间；nil 表示未激活。
	ActivateTime *time.Time
	// GatewayID 仅在当前网关有效且调用者可见时返回。
	GatewayID  uuid.UUID
	AttachTime *time.Time
	// GatewayOwner 用于独立核对网关的可见性。
	GatewayOwner Owner
	// DetachedCount 只在删除结果中设置，用于网关删除审计。
	DetachedCount int64
	// CredentialRevision 为凭证版本：创建时为 1，每次重置加 1。
	CredentialRevision int64
	// Revision 为乐观锁版本号（etag），也是领域事件的 aggregate_version。
	Revision int64
	// Connectivity 为连接状态；nil 表示从未上线。
	Connectivity *Connectivity
	CreatedAt    time.Time
	UpdatedAt    time.Time
	CreatedBy    string
	UpdatedBy    string
}

// State 返回对外合成的状态（第 5.3 节）。
func (d *Device) State() State {
	conn := ConnNone
	if d.Connectivity != nil {
		conn = d.Connectivity.State
	}
	return SynthesizeState(d.Enabled, d.ActivateTime != nil, conn)
}

// Owner 返回设备在数据范围判定中的归属。
func (d *Device) Owner() Owner {
	return Owner{TenantID: d.TenantID, OrgID: d.OrgID, CreatedBy: d.CreatedBy}
}

// Clone 返回设备的深拷贝（标签、位置与连接状态不与原对象共享）。
func (d *Device) Clone() *Device {
	out := *d
	out.Tags = maps.Clone(d.Tags)
	if d.AttachTime != nil {
		t := *d.AttachTime
		out.AttachTime = &t
	}
	if d.Location != nil {
		loc := *d.Location
		out.Location = &loc
	}
	if d.ActivateTime != nil {
		t := *d.ActivateTime
		out.ActivateTime = &t
	}
	if d.Connectivity != nil {
		c := *d.Connectivity
		out.Connectivity = &c
	}
	return &out
}

// SealedSecret 是信封加密后的 deviceSecret（密文与所用的 DEK 版本）。
type SealedSecret struct {
	Cipher     []byte
	KeyVersion uint32
}

// DeviceSecretRecord 是读取密钥时的一台设备：设备（数据范围判定与响应）与密文。
type DeviceSecretRecord struct {
	Device *Device
	Sealed SealedSecret
}

// DeviceSecretAudit 是 secret_reset 与 secret_revealed 审计的前后值：只含凭证版本，不含密钥（D17）。
type DeviceSecretAudit struct {
	CredentialRevision int64
}

// DevicePatchAudit 是 device.updated 审计的前值或后值：只含变化的字段，标签只含新增、删除或取值变化的键（D17）。
type DevicePatchAudit struct {
	// ID 为设备 ID。
	ID uuid.UUID
	// Fields 为本值包含的字段（FieldDisplayName 等）；不在其中的字段为零值。
	Fields []string
	DeviceSettings
}

// RevealedSecret 是查看密钥的结果中的一台设备。
type RevealedSecret struct {
	Device *Device
	Secret string
}

// CreatedDevice 是创建结果中的一台设备与其明文密钥。
type CreatedDevice struct {
	Device *Device
	Secret string
}
