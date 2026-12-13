package service

import (
	"math"
	"strings"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// 分组的 proto ↔ 领域模型转换（设计第 9.3 节）、列表的过滤与排序、审计值编码。

// 列表过滤字段（AIP-160 的 AND 子集，第 9.3 节）。
const (
	groupFilterDisplayName = "display_name"
	groupFilterType        = "type"
	groupFilterDevice      = "device"
)

// groupFilterFields 是 ListDeviceGroups 可过滤的字段：display_name 支持前缀；device 只支持 = 设备资源名。
var groupFilterFields = map[string]listing.FilterField{
	groupFilterDisplayName: {Prefix: true},
	groupFilterType:        {},
	groupFilterDevice:      {},
}

// groupOrderFields 是 ListDeviceGroups 可排序的字段。
var groupOrderFields = []string{"create_time", "display_name"}

// DeviceGroupName 返回分组资源名 deviceGroups/{id}。
func DeviceGroupName(id uuid.UUID) string { return biz.DeviceGroupResourceName(id) }

// groupParseName 解析分组资源名；非法时按「不存在」处理（metadata device_group）。
func groupParseName(name string) (uuid.UUID, error) {
	return aip.ParseName(name, biz.DeviceGroupCollection, biz.ErrDeviceGroupNotFound.WithMetadata("device_group", name))
}

// groupToProto 把分组转换为 API 表示。
func groupToProto(g *biz.DeviceGroup) *devicev1.DeviceGroup {
	return &devicev1.DeviceGroup{
		Name: DeviceGroupName(g.ID), DisplayName: g.DisplayName, Description: g.Description,
		Type:   devicev1.DeviceGroup_Type(g.Type), //nolint:gosec // 固定常量
		Filter: g.Filter, MemberCount: clampInt32(g.MemberCount),
		CreateTime: timestamppb.New(g.CreatedAt), UpdateTime: timestamppb.New(g.UpdatedAt), Etag: aip.Etag(g.Revision),
	}
}

// clampInt32 把计数转换为 int32（超出时取上限；成员数与列表总数远小于上限）。
func clampInt32(n int64) int32 {
	if n > math.MaxInt32 {
		return math.MaxInt32
	}
	return int32(n) //nolint:gosec // 已按上限截断
}

// groupSettingsFromProto 返回请求中分组的可设置字段。
func groupSettingsFromProto(g *devicev1.DeviceGroup) biz.GroupSettings {
	return biz.GroupSettings{DisplayName: g.GetDisplayName(), Description: g.GetDescription(), Filter: g.GetFilter()}
}

// groupUpdateFields 规范化 UpdateDeviceGroup 的掩码：只允许三个顶层字段；省略掩码时取请求中非零的这三个字段，"*" 为全部。
func groupUpdateFields(req *devicev1.UpdateDeviceGroupRequest) ([]string, error) {
	paths, err := aip.ResolveMask(req.GetUpdateMask(), req.GetDeviceGroup(), biz.GroupUpdatableFields...)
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

// groupQueryFromProto 解析 ListDeviceGroups 的过滤与排序：device 条件只支持 = 设备资源名，解析为设备 ID 放入 DeviceIDs；
// 其余条件交给 data 的白名单（type 取 TYPE_STATIC / TYPE_DYNAMIC）。
func groupQueryFromProto(filter, orderBy string, page listing.Page) (biz.GroupQuery, error) {
	conds, err := listing.ParseFilter(filter, groupFilterFields)
	if err != nil {
		return biz.GroupQuery{}, err
	}
	q := biz.GroupQuery{Page: page}
	for _, c := range conds {
		if c.Field != groupFilterDevice {
			q.Filter = append(q.Filter, c)
			continue
		}
		invalid := listing.InvalidFilter("device 只支持 = 设备资源名 devices/{id}")
		if c.Op != listing.OpEq || c.Prefix {
			return biz.GroupQuery{}, invalid
		}
		id, err := aip.ParseName(c.Value, biz.DeviceCollection, invalid)
		if err != nil {
			return biz.GroupQuery{}, err
		}
		q.DeviceIDs = append(q.DeviceIDs, id)
	}
	if q.OrderBy, err = listing.ParseOrderBy(orderBy, groupOrderFields...); err != nil {
		return biz.GroupQuery{}, err
	}
	return q, nil
}

// groupDeviceIDs 解析成员增删请求中的设备资源名；非法时按「不存在」处理（metadata device）。
func groupDeviceIDs(names []string) ([]uuid.UUID, error) {
	ids := make([]uuid.UUID, len(names))
	for i, name := range names {
		id, err := deviceParseName(name)
		if err != nil {
			return nil, err
		}
		ids[i] = id
	}
	return ids, nil
}

// RegisterGroupAudit 注册分组审计值的编码：分组（*biz.DeviceGroup）与成员增删的摘要。
func RegisterGroupAudit(c *aip.Codec) {
	aip.Register(c, func(v *biz.DeviceGroup) (proto.Message, error) { return groupToProto(v), nil })
	aip.Register(c, func(v *biz.GroupMembershipAudit) (proto.Message, error) {
		out := &devicev1.DeviceGroupMembershipAuditSummary{
			Devices: make([]string, 0, len(v.Devices)), MemberCount: clampInt32(v.MemberCount),
		}
		for _, id := range v.Devices {
			out.Devices = append(out.Devices, DeviceName(id))
		}
		return out, nil
	})
}
