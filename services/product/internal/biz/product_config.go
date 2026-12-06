package biz

import (
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// 产品配置（设计第 5.2 节）：取值与默认值、跨字段规则，以及 UpdateProduct 按叶子合并时使用的字段表。
// 「未设置」的表示：Duration 为 DurationUnset，枚举为 0，auth_types 为空；bool 的默认值即 false。WithDefaults 把未设置的项
// 补齐为默认值：写入前（请求中未提供、显式掩码中未设置的叶子恢复默认值）与回读后（旧行缺少的新字段，PG-51）都经过它。

// DurationUnset 表示 Duration 未设置（proto 中为 nil）。offline_debounce 的合法取值含 0，因此不能用 0 表示未设置。
const DurationUnset time.Duration = -1

// AuthType 是设备认证方式（取值与 iot.product.v1.AuthType 一致）。
type AuthType int32

// 认证方式。
const (
	AuthDeviceSecret AuthType = 1
	AuthX509         AuthType = 2
	AuthPSK          AuthType = 3
)

// RegistrationMode 是动态注册模式（取值与 DynamicRegistration.Mode 一致）。
type RegistrationMode int32

// 动态注册模式。
const (
	RegistrationPreRegistered RegistrationMode = 1
	RegistrationAutoCreate    RegistrationMode = 2
)

// ValidationMode 是物模型校验模式（取值与 RuntimeConfig.ValidationMode 一致）。
type ValidationMode int32

// 校验模式。
const (
	ValidationStrict  ValidationMode = 1
	ValidationLenient ValidationMode = 2
)

// OfflineQueuePolicy 是离线队列满时的策略（取值与 RuntimeConfig.OfflineQueuePolicy 一致）。
type OfflineQueuePolicy int32

// 离线队列策略。
const (
	QueueDropOldest   OfflineQueuePolicy = 1
	QueueRejectNewest OfflineQueuePolicy = 2
)

// 配置默认值（第 5.2 节）。
const (
	DefaultTokenTTL          = 24 * time.Hour
	DefaultPasswordMaxTTL    = 30 * 24 * time.Hour
	DefaultHeartbeatInterval = 300 * time.Second
	DefaultOfflineDebounce   = 5 * time.Second
	DefaultLateThreshold     = time.Hour
)

// DynamicRegistration 是一型一密动态注册配置。
type DynamicRegistration struct {
	Enabled bool
	Mode    RegistrationMode
}

// AccessConfig 是接入配置（connector、device 使用）；产品发布后锁定。
type AccessConfig struct {
	AuthTypes           []AuthType
	DynamicRegistration DynamicRegistration
	JITPEnabled         bool
	TokenTTL            time.Duration
	PasswordMaxTTL      time.Duration
}

// RuntimeConfig 是运行配置（processor、command、data、scheduler 使用）；任何状态都可修改。
type RuntimeConfig struct {
	HeartbeatInterval  time.Duration
	OfflineDebounce    time.Duration
	ValidationMode     ValidationMode
	LateThreshold      time.Duration
	DeviceLogEnabled   bool
	DebugEnabled       bool
	NumericIDCompat    bool
	BoolAsInt          bool
	OfflineQueuePolicy OfflineQueuePolicy
}

// WithDefaults 返回补齐默认值后的接入配置（auth_types 复制一份，不与输入共享底层数组）。
func (c AccessConfig) WithDefaults() AccessConfig {
	if len(c.AuthTypes) == 0 {
		c.AuthTypes = []AuthType{AuthDeviceSecret}
	} else {
		c.AuthTypes = slices.Clone(c.AuthTypes)
	}
	if c.DynamicRegistration.Mode == 0 {
		c.DynamicRegistration.Mode = RegistrationPreRegistered
	}
	fillDuration(&c.TokenTTL, DefaultTokenTTL)
	fillDuration(&c.PasswordMaxTTL, DefaultPasswordMaxTTL)
	return c
}

// WithDefaults 返回补齐默认值后的运行配置。
func (c RuntimeConfig) WithDefaults() RuntimeConfig {
	fillDuration(&c.HeartbeatInterval, DefaultHeartbeatInterval)
	fillDuration(&c.OfflineDebounce, DefaultOfflineDebounce)
	fillDuration(&c.LateThreshold, DefaultLateThreshold)
	if c.ValidationMode == 0 {
		c.ValidationMode = ValidationStrict
	}
	if c.OfflineQueuePolicy == 0 {
		c.OfflineQueuePolicy = QueueDropOldest
	}
	return c
}

func fillDuration(d *time.Duration, def time.Duration) {
	if *d == DurationUnset {
		*d = def
	}
}

// 跨字段规则（第 5.2 节，违反返回 PRODUCT_CONFIG_INVALID，metadata field、rule）。
const (
	RuleSubDeviceAuth             = "sub_device_auth"
	RuleJITPRequiresX509          = "jitp_requires_x509"
	RuleDynamicRegistrationSecret = "dynamic_registration_requires_device_secret"
)

// CheckConfigRules 校验已补齐默认值的配置在节点类型 nodeType 下的跨字段规则。
func CheckConfigRules(nodeType NodeType, a AccessConfig) error {
	switch {
	case nodeType == NodeSubDevice && !slices.Equal(a.AuthTypes, []AuthType{AuthDeviceSecret}):
		return configInvalid(FieldAuthTypes, RuleSubDeviceAuth)
	case nodeType == NodeSubDevice && a.JITPEnabled:
		return configInvalid(FieldJITPEnabled, RuleSubDeviceAuth)
	case a.JITPEnabled && !slices.Contains(a.AuthTypes, AuthX509):
		return configInvalid(FieldJITPEnabled, RuleJITPRequiresX509)
	case a.DynamicRegistration.Enabled && !slices.Contains(a.AuthTypes, AuthDeviceSecret):
		return configInvalid(FieldDynamicRegistrationEnabled, RuleDynamicRegistrationSecret)
	default:
		return nil
	}
}

func configInvalid(field, rule string) *errorx.Error {
	return ErrProductConfigInvalid.WithMetadata("field", field, "rule", rule)
}

// UpdateProduct 可更新的字段与配置叶子（路径与 Product 的 proto 字段一致）。
const (
	FieldDisplayName                = "display_name"
	FieldDescription                = "description"
	FieldAuthTypes                  = "access.auth_types"
	FieldDynamicRegistrationEnabled = "access.dynamic_registration.enabled"
	FieldDynamicRegistrationMode    = "access.dynamic_registration.mode"
	FieldJITPEnabled                = "access.jitp_enabled"
	FieldTokenTTL                   = "access.token_ttl"
	FieldPasswordMaxTTL             = "access.password_max_ttl"
	FieldHeartbeatInterval          = "runtime.heartbeat_interval"
	FieldOfflineDebounce            = "runtime.offline_debounce"
	FieldValidationMode             = "runtime.validation_mode"
	FieldLateThreshold              = "runtime.late_threshold"
	FieldDeviceLogEnabled           = "runtime.device_log_enabled"
	FieldDebugEnabled               = "runtime.debug_enabled"
	FieldNumericIDCompat            = "runtime.numeric_id_compat"
	FieldBoolAsInt                  = "runtime.bool_as_int"
	FieldOfflineQueuePolicy         = "runtime.offline_queue_policy"
)

// settingLeaf 是一个可更新的叶子：取值（用于比较）与赋值（从 src 复制到 dst）。
type settingLeaf struct {
	name string
	get  func(s *ProductSettings) any
	set  func(dst, src *ProductSettings)
}

func leaf[T any](name string, field func(s *ProductSettings) *T) settingLeaf {
	return settingLeaf{
		name: name,
		get:  func(s *ProductSettings) any { return *field(s) },
		set:  func(dst, src *ProductSettings) { *field(dst) = *field(src) },
	}
}

// settingLeaves 是全部可更新叶子（顺序即错误 metadata field 的检查顺序）。
var settingLeaves = []settingLeaf{
	leaf(FieldDisplayName, func(s *ProductSettings) *string { return &s.DisplayName }),
	leaf(FieldDescription, func(s *ProductSettings) *string { return &s.Description }),
	{
		name: FieldAuthTypes,
		get:  func(s *ProductSettings) any { return s.Access.AuthTypes },
		set:  func(dst, src *ProductSettings) { dst.Access.AuthTypes = slices.Clone(src.Access.AuthTypes) },
	},
	leaf(FieldDynamicRegistrationEnabled, func(s *ProductSettings) *bool {
		return &s.Access.DynamicRegistration.Enabled
	}),
	leaf(FieldDynamicRegistrationMode, func(s *ProductSettings) *RegistrationMode {
		return &s.Access.DynamicRegistration.Mode
	}),
	leaf(FieldJITPEnabled, func(s *ProductSettings) *bool { return &s.Access.JITPEnabled }),
	leaf(FieldTokenTTL, func(s *ProductSettings) *time.Duration { return &s.Access.TokenTTL }),
	leaf(FieldPasswordMaxTTL, func(s *ProductSettings) *time.Duration { return &s.Access.PasswordMaxTTL }),
	leaf(FieldHeartbeatInterval, func(s *ProductSettings) *time.Duration { return &s.Runtime.HeartbeatInterval }),
	leaf(FieldOfflineDebounce, func(s *ProductSettings) *time.Duration { return &s.Runtime.OfflineDebounce }),
	leaf(FieldValidationMode, func(s *ProductSettings) *ValidationMode { return &s.Runtime.ValidationMode }),
	leaf(FieldLateThreshold, func(s *ProductSettings) *time.Duration { return &s.Runtime.LateThreshold }),
	leaf(FieldDeviceLogEnabled, func(s *ProductSettings) *bool { return &s.Runtime.DeviceLogEnabled }),
	leaf(FieldDebugEnabled, func(s *ProductSettings) *bool { return &s.Runtime.DebugEnabled }),
	leaf(FieldNumericIDCompat, func(s *ProductSettings) *bool { return &s.Runtime.NumericIDCompat }),
	leaf(FieldBoolAsInt, func(s *ProductSettings) *bool { return &s.Runtime.BoolAsInt }),
	leaf(FieldOfflineQueuePolicy, func(s *ProductSettings) *OfflineQueuePolicy {
		return &s.Runtime.OfflineQueuePolicy
	}),
}

// SettingLeaves 把规范化后的 update_mask 路径展开为叶子：消息字段（access、runtime、access.dynamic_registration）展开为
// 其下全部叶子（整体替换，未设置的子字段恢复默认值），叶子原样返回。不是可更新字段的路径返回 nil。
func SettingLeaves(path string) []string {
	var out []string
	for _, l := range settingLeaves {
		if l.name == path || strings.HasPrefix(l.name, path+".") {
			out = append(out, l.name)
		}
	}
	return out
}

// applySettings 返回 base 中 fields 列出的叶子替换为 values 对应取值后的结果，再补齐默认值。
func applySettings(base, values ProductSettings, fields []string) ProductSettings {
	out := base
	out.Access.AuthTypes = slices.Clone(base.Access.AuthTypes)
	for _, l := range settingLeaves {
		if slices.Contains(fields, l.name) {
			l.set(&out, &values)
		}
	}
	out.Access = out.Access.WithDefaults()
	out.Runtime = out.Runtime.WithDefaults()
	return out
}

// changedSettings 返回 a 与 b 取值不同的叶子（按 settingLeaves 的顺序）。
func changedSettings(a, b *ProductSettings) []string {
	var out []string
	for _, l := range settingLeaves {
		if !reflect.DeepEqual(l.get(a), l.get(b)) {
			out = append(out, l.name)
		}
	}
	return out
}
