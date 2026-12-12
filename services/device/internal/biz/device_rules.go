package biz

import (
	"errors"
	"math"
	"slices"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/protocol/identity"
	"github.com/linxin2429/Starling/protocol/tag"
)

// 设备字段的规则（设计第 5.2、5.4 节）：身份（protocol/identity）、标签（protocol/tag 加平台保留前缀）、位置的取值范围。
// 违反时返回 INVALID_ARGUMENT，metadata 为 field.<路径> = <rule>（只由固定的字段路径与规则组成，不回显输入值）。

// RuleReservedKey 是标签键使用平台保留前缀 sys_ 的规则（protocol/tag 不检查保留前缀，由 biz 判定）。
const RuleReservedKey = "reserved_key"

// 位置的规则。
const (
	// RuleOutOfRange 表示经度、纬度或海拔越界（含 NaN 与无穷）。
	RuleOutOfRange = "out_of_range"
	// RuleInvalidCoordinateSystem 表示坐标系不是 wgs84 / gcj02 / bd09。
	RuleInvalidCoordinateSystem = "invalid_coordinate_system"
	// RuleInvalidDeviceName 表示 deviceName 不符合协议 §2.1。
	RuleInvalidDeviceName = "invalid_device_name"
)

// 位置的取值范围（第 5.4 节，与 device 表的 CHECK 一致）。
const (
	minAltitude = -11000
	maxAltitude = 100000
)

// ValidateDeviceName 校验 deviceName（协议 §2.1，^[A-Za-z0-9_@:-]{4,64}$）；field 为字段路径。
func ValidateDeviceName(field, name string) error {
	if identity.ValidateDeviceName(name) != nil {
		return InvalidField(field, RuleInvalidDeviceName)
	}
	return nil
}

// CheckTags 按第 5.4 节校验标签：条数、键与值的格式、合计字节数（protocol/tag.ValidateSet），以及平台保留前缀 sys_
// （不区分大小写）。不合法时返回 *tag.Error（保留前缀为 RuleReservedKey），导入任务据此生成失败明细。
func CheckTags(tags map[string]string) *tag.Error {
	if err := tag.ValidateSet(tags); err != nil {
		var te *tag.Error
		if errors.As(err, &te) {
			return te
		}
		return &tag.Error{Rule: tag.RuleInvalidKey, Message: err.Error()}
	}
	keys := make([]string, 0, len(tags))
	for k := range tags {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		if tag.IsReserved(k) {
			return &tag.Error{Rule: RuleReservedKey, Key: k, Message: "sys_ 前缀为平台保留"}
		}
	}
	return nil
}

// ValidateTags 校验标签；prefix 为标签所在消息的字段路径（如 device），错误的 metadata 为 field.<prefix>.tags[.<键>]。
func ValidateTags(prefix string, tags map[string]string) error {
	te := CheckTags(tags)
	if te == nil {
		return nil
	}
	field := prefix + ".tags"
	if te.Key != "" {
		field += "." + te.Key
	}
	return InvalidField(field, te.Rule)
}

// ValidateLocation 校验位置（nil 表示未设置）：经度 [-180, 180]、纬度 [-90, 90]、海拔 [-11000, 100000] 米，坐标系为
// wgs84 / gcj02 / bd09。prefix 为位置所在消息的字段路径。
func ValidateLocation(prefix string, loc *Location) error {
	if loc == nil {
		return nil
	}
	field := prefix + ".location"
	switch {
	case !inRange(loc.Longitude, -180, 180) || !inRange(loc.Latitude, -90, 90) ||
		!inRange(loc.Altitude, minAltitude, maxAltitude):
		return InvalidField(field, RuleOutOfRange)
	case loc.CoordinateSystem != CoordWGS84 && loc.CoordinateSystem != CoordGCJ02 && loc.CoordinateSystem != CoordBD09:
		return InvalidField(field, RuleInvalidCoordinateSystem)
	}
	return nil
}

func inRange(v, lo, hi float64) bool { return !math.IsNaN(v) && v >= lo && v <= hi }

// departmentName 返回部门资源名（DEVICE_DEPARTMENT_INVALID 的 metadata department）；uuid.Nil 为空串。
func departmentName(org uuid.UUID) string {
	if org == uuid.Nil {
		return ""
	}
	return departmentCollection + "/" + org.String()
}

// productName 返回产品资源名（DEVICE_PRODUCT_NOT_FOUND 等的 metadata product）。
func productName(id uuid.UUID) string { return "products/" + id.String() }

// deviceNotFound 返回设备不可见的错误（metadata device 为资源名）。
func deviceNotFound(id uuid.UUID) *errorx.Error {
	return ErrDeviceNotFound.WithMetadata("device", DeviceResourceName(id))
}

// sameTags 判断两组标签是否相同（nil 与空相同）。
func sameTags(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if w, ok := b[k]; !ok || w != v {
			return false
		}
	}
	return true
}

// sameLocation 判断两个位置是否相同。
func sameLocation(a, b *Location) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

// tagDiff 返回标签的变化：old 为删除或取值变化的键的旧值，updated 为新增或取值变化的键的新值（D17）。
func tagDiff(before, after map[string]string) (old, updated map[string]string) {
	old, updated = map[string]string{}, map[string]string{}
	for k, v := range before {
		if w, ok := after[k]; !ok || w != v {
			old[k] = v
		}
	}
	for k, v := range after {
		if w, ok := before[k]; !ok || w != v {
			updated[k] = v
		}
	}
	return old, updated
}

// visibleOrNotFound 在设备对已展开的范围 scope 不可见时返回 DEVICE_NOT_FOUND（BOLA）。
func visibleOrNotFound(scope authz.ScopeFilter, d *Device) error {
	if !Visible(scope, d.Owner()) {
		return deviceNotFound(d.ID)
	}
	return nil
}
