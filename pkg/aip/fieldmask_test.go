package aip_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/errorx"
)

// productAllowed 与 productExpand 是 UpdateProduct 形态的白名单与按叶子展开的消息字段。
var (
	productAllowed = []string{"display_name", "description", "access", "runtime"}
	productExpand  = []string{"access", "runtime", "access.dynamic_registration"}
)

func mask(paths ...string) *fieldmaskpb.FieldMask { return &fieldmaskpb.FieldMask{Paths: paths} }

func TestResolveMask(t *testing.T) {
	t.Parallel()
	p := &productv1.Product{DisplayName: "x", Runtime: &productv1.RuntimeConfig{DebugEnabled: true}, Etag: `"1"`}
	tests := []struct {
		name string
		mask *fieldmaskpb.FieldMask
		want []string
	}{
		// 隐式掩码取已设置的顶层字段
		{"implicit", nil, []string{"display_name", "runtime"}},
		{"wildcard", mask("*"), []string{"access", "description", "display_name", "runtime"}},
		{
			"explicit_dedup_sorted", mask("runtime.debug_enabled", "display_name", "display_name"),
			[]string{"display_name", "runtime.debug_enabled"},
		},
		{"nested_message", mask("access.dynamic_registration"), []string{"access.dynamic_registration"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := aip.ResolveMask(tt.mask, p, productAllowed...)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

// TestResolveMaskSubPaths 覆盖顶层消息字段的子路径、去重与隐式掩码（iam SecurityPolicy 的形态）。
func TestResolveMaskSubPaths(t *testing.T) {
	t.Parallel()
	msg := &iamv1.SecurityPolicy{
		LockoutPolicy: &iamv1.SecurityPolicy_LockoutPolicy{MaxFailures: 5},
		Etag:          "e",
	}
	allowed := []string{"password_policy", "lockout_policy", "login_ip_allowlist"}

	got, err := aip.ResolveMask(nil, msg, allowed...)
	require.NoError(t, err)
	assert.Equal(t, []string{"lockout_policy"}, got, "隐式掩码只取已设置且可更新的字段")

	got, err = aip.ResolveMask(mask("*"), msg, allowed...)
	require.NoError(t, err)
	assert.Equal(t, []string{"lockout_policy", "login_ip_allowlist", "password_policy"}, got)

	got, err = aip.ResolveMask(mask("lockout_policy.max_failures", "login_ip_allowlist", "lockout_policy.max_failures"),
		msg, allowed...)
	require.NoError(t, err)
	assert.Equal(t, []string{"lockout_policy.max_failures", "login_ip_allowlist"}, got)
	assert.True(t, aip.MaskHas(got, "lockout_policy"))
	assert.True(t, aip.MaskHas(got, "lockout_policy.max_failures"))
	assert.False(t, aip.MaskHas(got, "password_policy"))
	assert.True(t, aip.MaskHas([]string{"lockout_policy"}, "lockout_policy.lock_duration"))

	for _, bad := range [][]string{{"etag"}, {"name"}, {"nope"}, {"lockout_policy.nope"}, {"*", "etag"}} {
		_, err := aip.ResolveMask(mask(bad...), msg, allowed...)
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), "%v", bad)
	}
}

// TestResolveMaskNestedAllowed 覆盖 allowed 中带点号的路径：通配展开为顶层字段，子路径只对顶层条目放行。
func TestResolveMaskNestedAllowed(t *testing.T) {
	t.Parallel()
	msg := &iamv1.SecurityPolicy{LockoutPolicy: &iamv1.SecurityPolicy_LockoutPolicy{MaxFailures: 5}}
	allowed := []string{"lockout_policy.max_failures", "login_ip_allowlist"}
	got, err := aip.ResolveMask(mask("*"), msg, allowed...)
	require.NoError(t, err)
	assert.Equal(t, []string{"lockout_policy", "login_ip_allowlist"}, got)
	got, err = aip.ResolveMask(mask("lockout_policy.max_failures"), msg, allowed...)
	require.NoError(t, err)
	assert.Equal(t, []string{"lockout_policy.max_failures"}, got)
	_, err = aip.ResolveMask(mask("lockout_policy.lock_duration"), msg, allowed...)
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))

	got, err = aip.ResolveMask(nil, &iamv1.SecurityPolicy{}, "lockout_policy")
	require.NoError(t, err)
	assert.Empty(t, got)
}

func TestResolveMaskErrors(t *testing.T) {
	t.Parallel()
	p := &productv1.Product{DisplayName: "x"}
	tests := []struct {
		name string
		mask *fieldmaskpb.FieldMask
	}{
		{"unknown_path", mask("nope")},
		{"not_allowed", mask("node_type")},
		{"wildcard_mixed", mask("*", "display_name")},
		{"output_only", mask("product_key")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := aip.ResolveMask(tt.mask, p, productAllowed...)
			e := errorx.From(err)
			assert.Equal(t, errorx.CodeInvalidArgument, e.Code())
			assert.Equal(t, "请求参数校验失败", e.Message())
			assert.Contains(t, e.Metadata(), "field.update_mask")
		})
	}
}

func TestResolveLeafMask(t *testing.T) {
	t.Parallel()
	p := &productv1.Product{
		Name:        "products/x", // 不在白名单中的已设置字段被忽略
		DisplayName: "温湿度",
		Access: &productv1.AccessConfig{
			JitpEnabled:         false, // 零值视为未提供
			AuthTypes:           []productv1.AuthType{productv1.AuthType_AUTH_TYPE_DEVICE_SECRET},
			DynamicRegistration: &productv1.DynamicRegistration{Enabled: true},
		},
		Runtime: &productv1.RuntimeConfig{
			DebugEnabled: true, OfflineDebounce: durationpb.New(0), // Duration 已设置即为提供（即使为 0）
		},
	}
	tests := []struct {
		name   string
		mask   *fieldmaskpb.FieldMask
		msg    *productv1.Product
		expand []string
		want   []string
	}{
		{"implicit_leaves", nil, p, productExpand, []string{
			"access.auth_types", "access.dynamic_registration.enabled", "display_name", "runtime.debug_enabled",
			"runtime.offline_debounce",
		}},
		// 只带 runtime 的单个叶子：兄弟字段不出现在掩码中
		{
			"single_leaf", mask(), &productv1.Product{Runtime: &productv1.RuntimeConfig{BoolAsInt: true}},
			productExpand,
			[]string{"runtime.bool_as_int"},
		},
		// 已设置但为空的消息不展开出任何叶子
		{"empty_message", nil, &productv1.Product{Access: &productv1.AccessConfig{}}, productExpand, []string{}},
		// 未在 expand 中的消息字段作为整体
		{
			"not_expanded", nil, p,
			[]string{"access"},
			[]string{"access.auth_types", "access.dynamic_registration", "display_name", "runtime"},
		},
		// 显式掩码：路径指向消息字段时整体替换
		{
			"explicit_message", mask("access.dynamic_registration"), p, productExpand,
			[]string{"access.dynamic_registration"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			got, err := aip.ResolveLeafMask(tt.mask, tt.msg, tt.expand, productAllowed...)
			require.NoError(t, err)
			if len(tt.want) == 0 {
				assert.Empty(t, got)
				return
			}
			assert.Equal(t, tt.want, got)
		})
	}

	t.Run("explicit_not_allowed", func(t *testing.T) {
		t.Parallel()
		_, err := aip.ResolveLeafMask(mask("state"), p, productExpand, productAllowed...)
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	})
}

func TestMaskHas(t *testing.T) {
	t.Parallel()
	m := []string{"access.dynamic_registration", "display_name"}
	tests := []struct {
		name string
		path string
		want bool
	}{
		{"exact", "display_name", true},
		{"ancestor", "access", true},
		{"descendant", "access.dynamic_registration.mode", true},
		{"sibling", "access.jitp_enabled", false},
		{"name_prefix_only", "display", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, aip.MaskHas(m, tt.path))
		})
	}
}
