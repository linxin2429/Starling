package service

import (
	"fmt"
	"maps"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// 设备的 proto ↔ 领域模型转换（设计第 9.3 节）与审计值编码。Device 资源不含密钥（D3）。

// 资源名的集合段。
const (
	productCollection    = "products"
	departmentCollection = "departments"
)

// deviceOrderField 是 ListDevices 唯一可排序的字段（D15）。
const deviceOrderField = "create_time"

// 坐标系的 proto 枚举 ↔ 领域取值（未指定按 WGS-84）。
var coordinateSystems = map[commonv1.CoordinateSystem]biz.CoordinateSystem{
	commonv1.CoordinateSystem_COORDINATE_SYSTEM_UNSPECIFIED: biz.CoordWGS84,
	commonv1.CoordinateSystem_COORDINATE_SYSTEM_WGS84:       biz.CoordWGS84,
	commonv1.CoordinateSystem_COORDINATE_SYSTEM_GCJ02:       biz.CoordGCJ02,
	commonv1.CoordinateSystem_COORDINATE_SYSTEM_BD09:        biz.CoordBD09,
}

// 连接状态的领域取值 → proto 枚举。
var connStates = map[biz.ConnState]devicev1.DeviceConnectivity_State{
	biz.ConnOnline:   devicev1.DeviceConnectivity_STATE_ONLINE,
	biz.ConnOffline:  devicev1.DeviceConnectivity_STATE_OFFLINE,
	biz.ConnSleeping: devicev1.DeviceConnectivity_STATE_SLEEPING,
}

// DeviceName 返回设备资源名 devices/{id}。
func DeviceName(id uuid.UUID) string { return biz.DeviceResourceName(id) }

// deviceParseName 解析设备资源名；非法时按「不存在」处理（BOLA，metadata device）。
func deviceParseName(name string) (uuid.UUID, error) {
	return aip.ParseName(name, biz.DeviceCollection, biz.ErrDeviceNotFound.WithMetadata("device", name))
}

// deviceToProto 把设备转换为 API 表示（不含密钥）。
func deviceToProto(d *biz.Device) *devicev1.Device {
	out := &devicev1.Device{
		Name: DeviceName(d.ID), Product: productCollection + "/" + d.ProductID.String(), ProductKey: d.ProductKey,
		DeviceName: d.Name, DisplayName: d.DisplayName, State: devicev1.Device_State(d.State()), //nolint:gosec // 固定常量
		Tags: maps.Clone(d.Tags), Location: locationToProto(d.Location), Department: departmentName(d.OrgID),
		CreateTime: timestamppb.New(d.CreatedAt), UpdateTime: timestamppb.New(d.UpdatedAt), Etag: aip.Etag(d.Revision),
	}
	if d.ActivateTime != nil {
		out.ActivateTime = timestamppb.New(*d.ActivateTime)
	}
	if d.GatewayID != uuid.Nil {
		out.Gateway = DeviceName(d.GatewayID)
	}
	if d.AttachTime != nil {
		out.AttachTime = timestamppb.New(*d.AttachTime)
	}
	if c := d.Connectivity; c != nil {
		out.Connectivity = &devicev1.DeviceConnectivity{
			State: connStates[c.State], ChangeTime: timestamppb.New(c.ChangeTime), Reason: c.Reason,
			Protocol: c.Protocol, Epoch: c.Epoch,
		}
	}
	return out
}

// departmentName 返回部门资源名；uuid.Nil 为空串（未指定部门）。
func departmentName(org uuid.UUID) string {
	if org == uuid.Nil {
		return ""
	}
	return departmentCollection + "/" + org.String()
}

func locationToProto(loc *biz.Location) *commonv1.GeoLocation {
	if loc == nil {
		return nil
	}
	cs := commonv1.CoordinateSystem_COORDINATE_SYSTEM_WGS84
	for k, v := range coordinateSystems {
		if v == loc.CoordinateSystem && k != commonv1.CoordinateSystem_COORDINATE_SYSTEM_UNSPECIFIED {
			cs = k
		}
	}
	return &commonv1.GeoLocation{
		Longitude: loc.Longitude, Latitude: loc.Latitude, Altitude: loc.Altitude, CoordinateSystem: cs,
	}
}

// locationFromProto 把请求中的位置转换为领域取值；未知的坐标系为空串（由 biz 判定为不合法）。
func locationFromProto(loc *commonv1.GeoLocation) *biz.Location {
	if loc == nil {
		return nil
	}
	return &biz.Location{
		Longitude: loc.GetLongitude(), Latitude: loc.GetLatitude(), Altitude: loc.GetAltitude(),
		CoordinateSystem: coordinateSystems[loc.GetCoordinateSystem()],
	}
}

// settingsFromProto 把请求中设备的可修改字段转换为领域取值；部门资源名非法时返回 DEVICE_DEPARTMENT_INVALID。
func settingsFromProto(d *devicev1.Device) (biz.DeviceSettings, error) {
	out := biz.DeviceSettings{
		DisplayName: d.GetDisplayName(), Tags: maps.Clone(d.GetTags()), Location: locationFromProto(d.GetLocation()),
	}
	if dept := d.GetDepartment(); dept != "" {
		id, err := aip.ParseName(dept, departmentCollection,
			biz.ErrDeviceDepartmentInvalid.WithMetadata("department", dept))
		if err != nil {
			return biz.DeviceSettings{}, err
		}
		out.OrgID = id
	}
	return out, nil
}

// createFromProto 把 CreateDeviceRequest.device 转换为用例输入；产品资源名非法时返回 DEVICE_PRODUCT_NOT_FOUND。
// 产品与设备名为空时保留零值，由 biz 判定必填（API-113）。
func createFromProto(tenantID uuid.UUID, d *devicev1.Device) (biz.CreateDeviceInput, error) {
	settings, err := settingsFromProto(d)
	if err != nil {
		return biz.CreateDeviceInput{}, err
	}
	in := biz.CreateDeviceInput{TenantID: tenantID, Name: d.GetDeviceName(), Settings: settings}
	if p := d.GetProduct(); p != "" {
		id, err := aip.ParseName(p, productCollection, biz.ErrDeviceProductNotFound.WithMetadata("product", p))
		if err != nil {
			return biz.CreateDeviceInput{}, err
		}
		in.ProductID = id
	}
	return in, nil
}

// deviceUpdateFields 规范化 UpdateDevice 的掩码：只允许四个顶层字段（tags 与 location 整体替换，不接受子路径）；
// 省略掩码时取请求中非零的这四个字段，"*" 为全部四个。
func deviceUpdateFields(req *devicev1.UpdateDeviceRequest) ([]string, error) {
	paths, err := aip.ResolveMask(req.GetUpdateMask(), req.GetDevice(), biz.DeviceUpdatableFields...)
	if err != nil {
		return nil, err
	}
	for _, p := range paths {
		if strings.Contains(p, ".") {
			return nil, biz.InvalidField("update_mask", "不支持更新字段 "+p)
		}
	}
	return paths, nil
}

// deviceOrder 解析 order_by：只允许 create_time（默认降序），返回是否升序与规范化的排序（分页令牌的摘要）。
func deviceOrder(orderBy string) (bool, string, error) {
	fields, err := listing.ParseOrderBy(orderBy, deviceOrderField)
	if err != nil {
		return false, "", err
	}
	if len(fields) > 1 {
		return false, "", biz.InvalidField("order_by", "只能按 create_time 排序")
	}
	if len(fields) == 1 && !fields[0].Desc {
		return true, deviceOrderField + " asc", nil
	}
	return false, deviceOrderField + " desc", nil
}

// cursorFromKeyset 解析分页令牌中的键集游标（[created_at RFC 3339, id]）；为空表示从头开始。
func cursorFromKeyset(keyset []string) (*biz.DeviceCursor, error) {
	if len(keyset) == 0 {
		return nil, nil //nolint:nilnil // 没有游标
	}
	if len(keyset) != 2 {
		return nil, pagination.ErrInvalidPageToken
	}
	t, terr := time.Parse(time.RFC3339Nano, keyset[0])
	id, ierr := uuid.Parse(keyset[1])
	if terr != nil || ierr != nil {
		return nil, pagination.ErrInvalidPageToken
	}
	return &biz.DeviceCursor{CreatedAt: t, ID: id}, nil
}

// keysetOf 返回设备作为键集游标的取值。
func keysetOf(d *biz.Device) []string {
	return []string{d.CreatedAt.UTC().Format(time.RFC3339Nano), d.ID.String()}
}

// RegisterDeviceAudit 注册设备审计值的编码：设备（*biz.Device）、PATCH 的前后值（只含变化的字段）、密钥与调试摘要。
func RegisterDeviceAudit(c *aip.Codec) {
	aip.Register(c, func(v *biz.TopologyAudit) (proto.Message, error) {
		if v.Before != nil {
			value, err := audit.Redact(deviceToProto(v.Before))
			if err != nil {
				return nil, err
			}
			value.Fields["detached_count"] = structpb.NewNumberValue(float64(v.Detached))
			return value, nil
		}
		names := make([]any, len(v.Changed))
		for i, id := range v.Changed {
			names[i] = DeviceName(id)
		}
		return structpb.NewStruct(map[string]any{"sub_devices": names})
	})
	aip.Register(c, func(v *biz.Device) (proto.Message, error) { return deviceToProto(v), nil })
	aip.Register(c, func(v *biz.DevicePatchAudit) (proto.Message, error) { return patchToProto(v) })
	aip.Register(c, func(v *biz.DeviceDebugAudit) (proto.Message, error) {
		return &devicev1.DeviceDebugAuditSummary{
			Mid: v.MID.String(), Topic: v.Topic, PayloadSizeBytes: v.PayloadSize,
		}, nil
	})
	aip.Register(c, func(v *biz.DeviceSecretAudit) (proto.Message, error) {
		return &devicev1.DeviceSecretAuditSummary{CredentialRevision: v.CredentialRevision}, nil
	})
}

// patchToProto 把 device.updated 的前值或后值转换为只含变化字段的 Device。
func patchToProto(v *biz.DevicePatchAudit) (*devicev1.Device, error) {
	out := &devicev1.Device{Name: DeviceName(v.ID)}
	for _, f := range v.Fields {
		switch f {
		case biz.FieldDisplayName:
			out.DisplayName = v.DisplayName
		case biz.FieldTags:
			out.Tags = maps.Clone(v.Tags)
		case biz.FieldLocation:
			out.Location = locationToProto(v.Location)
		case biz.FieldDepartment:
			out.Department = departmentName(v.OrgID)
		default:
			return nil, fmt.Errorf("device: 审计值含未知字段 %s", f)
		}
	}
	return out, nil
}
