package biz

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// unsetSettings 返回全部配置项都未设置的取值（请求中未提供配置时 service 层的转换结果）。
func unsetSettings() ProductSettings {
	return ProductSettings{
		Access: AccessConfig{TokenTTL: DurationUnset, PasswordMaxTTL: DurationUnset},
		Runtime: RuntimeConfig{
			HeartbeatInterval: DurationUnset, OfflineDebounce: DurationUnset, LateThreshold: DurationUnset,
		},
	}
}

func defaultAccess() AccessConfig {
	return AccessConfig{
		AuthTypes: []AuthType{AuthDeviceSecret}, DynamicRegistration: DynamicRegistration{Mode: RegistrationPreRegistered},
		TokenTTL: DefaultTokenTTL, PasswordMaxTTL: DefaultPasswordMaxTTL,
	}
}

func defaultRuntime() RuntimeConfig {
	return RuntimeConfig{
		HeartbeatInterval: DefaultHeartbeatInterval, OfflineDebounce: DefaultOfflineDebounce,
		ValidationMode: ValidationStrict, LateThreshold: DefaultLateThreshold, OfflineQueuePolicy: QueueDropOldest,
	}
}

func TestConfigWithDefaults(t *testing.T) {
	t.Parallel()
	s := unsetSettings()
	assert.Equal(t, defaultAccess(), s.Access.WithDefaults(), "全部未设置时取默认值")
	assert.Equal(t, defaultRuntime(), s.Runtime.WithDefaults())

	// 已设置的取值保留；offline_debounce 的 0 是合法取值，不被当作未设置
	set := RuntimeConfig{
		HeartbeatInterval: time.Minute, OfflineDebounce: 0, ValidationMode: ValidationLenient,
		LateThreshold: 2 * time.Hour, DebugEnabled: true, OfflineQueuePolicy: QueueRejectNewest,
	}
	assert.Equal(t, set, set.WithDefaults())
	a := AccessConfig{
		AuthTypes: []AuthType{AuthX509}, DynamicRegistration: DynamicRegistration{Enabled: true},
		TokenTTL: time.Hour, PasswordMaxTTL: 2 * time.Hour,
	}
	got := a.WithDefaults()
	assert.Equal(t, RegistrationPreRegistered, got.DynamicRegistration.Mode, "开启动态注册时模式默认预注册")
	got.AuthTypes[0] = AuthPSK
	assert.Equal(t, AuthX509, a.AuthTypes[0], "不与输入共享底层数组")
}

func TestCheckConfigRules(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		node      NodeType
		access    AccessConfig
		wantField string
		wantRule  string
	}{
		{name: "默认配置", node: NodeDirect, access: defaultAccess()},
		{name: "子设备默认配置", node: NodeSubDevice, access: defaultAccess()},
		{
			name: "子设备只能一机一密", node: NodeSubDevice,
			access:    AccessConfig{AuthTypes: []AuthType{AuthDeviceSecret, AuthX509}},
			wantField: FieldAuthTypes, wantRule: RuleSubDeviceAuth,
		},
		{
			name: "子设备不能开启 JITP", node: NodeSubDevice,
			access:    AccessConfig{AuthTypes: []AuthType{AuthDeviceSecret}, JITPEnabled: true},
			wantField: FieldJITPEnabled, wantRule: RuleSubDeviceAuth,
		},
		{
			name: "JITP 要求 X509", node: NodeGateway,
			access:    AccessConfig{AuthTypes: []AuthType{AuthDeviceSecret}, JITPEnabled: true},
			wantField: FieldJITPEnabled, wantRule: RuleJITPRequiresX509,
		},
		{
			name: "JITP 与 X509", node: NodeDirect,
			access: AccessConfig{AuthTypes: []AuthType{AuthX509}, JITPEnabled: true},
		},
		{
			name: "动态注册要求一机一密", node: NodeDirect,
			access: AccessConfig{
				AuthTypes: []AuthType{AuthX509, AuthPSK}, DynamicRegistration: DynamicRegistration{Enabled: true},
			},
			wantField: FieldDynamicRegistrationEnabled, wantRule: RuleDynamicRegistrationSecret,
		},
		{
			name: "动态注册与一机一密", node: NodeDirect,
			access: AccessConfig{
				AuthTypes: []AuthType{AuthPSK, AuthDeviceSecret}, DynamicRegistration: DynamicRegistration{Enabled: true},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := CheckConfigRules(tt.node, tt.access)
			if tt.wantRule == "" {
				assert.NoError(t, err)
				return
			}
			assert.ErrorIs(t, err, ErrProductConfigInvalid)
			md := errorx.From(err).Metadata()
			assert.Equal(t, tt.wantField, md["field"])
			assert.Equal(t, tt.wantRule, md["rule"])
		})
	}
}

func TestSettingLeaves(t *testing.T) {
	t.Parallel()
	tests := []struct {
		path string
		want []string
	}{
		{"display_name", []string{FieldDisplayName}},
		{"access", []string{
			FieldAuthTypes, FieldDynamicRegistrationEnabled, FieldDynamicRegistrationMode, FieldJITPEnabled,
			FieldTokenTTL, FieldPasswordMaxTTL,
		}},
		{"access.dynamic_registration", []string{FieldDynamicRegistrationEnabled, FieldDynamicRegistrationMode}},
		{"runtime", []string{
			FieldHeartbeatInterval, FieldOfflineDebounce, FieldValidationMode, FieldLateThreshold,
			FieldDeviceLogEnabled, FieldDebugEnabled, FieldNumericIDCompat, FieldBoolAsInt, FieldOfflineQueuePolicy,
		}},
		{FieldOfflineDebounce, []string{FieldOfflineDebounce}},
		{"access.token_ttl.seconds", nil},
		{"node_type", nil},
	}
	for _, tt := range tests {
		t.Run(tt.path, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, SettingLeaves(tt.path))
		})
	}
}

func TestApplySettings(t *testing.T) {
	t.Parallel()
	base := ProductSettings{
		DisplayName: "温控", Description: "d",
		Access: AccessConfig{
			AuthTypes: []AuthType{AuthDeviceSecret, AuthX509}, JITPEnabled: true,
			DynamicRegistration: DynamicRegistration{Enabled: true, Mode: RegistrationAutoCreate},
			TokenTTL:            time.Hour, PasswordMaxTTL: 48 * time.Hour,
		},
		Runtime: RuntimeConfig{
			HeartbeatInterval: time.Minute, OfflineDebounce: 0, ValidationMode: ValidationLenient,
			LateThreshold: time.Hour, DebugEnabled: true, OfflineQueuePolicy: QueueRejectNewest,
		},
	}
	values := unsetSettings()
	values.Runtime.DeviceLogEnabled = true
	values.Access.DynamicRegistration.Enabled = true

	tests := []struct {
		name   string
		fields []string
		check  func(t *testing.T, got ProductSettings)
	}{
		{"只改一个叶子，兄弟字段不变", []string{FieldDeviceLogEnabled}, func(t *testing.T, got ProductSettings) {
			want := base
			want.Runtime.DeviceLogEnabled = true
			assert.Equal(t, want, got)
		}},
		{"显式叶子未设置时恢复默认值", []string{FieldOfflineDebounce, FieldValidationMode}, func(t *testing.T, got ProductSettings) {
			assert.Equal(t, DefaultOfflineDebounce, got.Runtime.OfflineDebounce)
			assert.Equal(t, ValidationStrict, got.Runtime.ValidationMode)
			assert.Equal(t, base.Runtime.HeartbeatInterval, got.Runtime.HeartbeatInterval)
		}},
		{
			"整体替换 dynamic_registration，未设置的 mode 恢复预注册", SettingLeaves("access.dynamic_registration"),
			func(t *testing.T, got ProductSettings) {
				assert.Equal(t, DynamicRegistration{Enabled: true, Mode: RegistrationPreRegistered},
					got.Access.DynamicRegistration)
				assert.True(t, got.Access.JITPEnabled)
			},
		},
		{"整体替换 access", SettingLeaves("access"), func(t *testing.T, got ProductSettings) {
			want := defaultAccess()
			want.DynamicRegistration.Enabled = true
			assert.Equal(t, want, got.Access)
			assert.Equal(t, base.Runtime, got.Runtime)
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got := applySettings(base, values, tt.fields)
			tt.check(t, got)
			assert.Equal(t, []AuthType{AuthDeviceSecret, AuthX509}, base.Access.AuthTypes, "不修改基准")
		})
	}

	changed := changedSettings(&base, &ProductSettings{
		DisplayName: "温控", Description: "x", Access: base.Access, Runtime: base.Runtime,
	})
	assert.Equal(t, []string{FieldDescription}, changed)
}
