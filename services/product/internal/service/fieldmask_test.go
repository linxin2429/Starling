package service

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
)

// productAllowed 与 productExpand 是 UpdateProduct 形态的白名单与按叶子展开的消息字段（设计第 9.1 节）。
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
			got, err := ResolveMask(tt.mask, p, productAllowed...)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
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
			_, err := ResolveMask(tt.mask, p, productAllowed...)
			e := errorx.From(err)
			assert.Equal(t, errorx.CodeInvalidArgument, e.Code())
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
			got, err := ResolveLeafMask(tt.mask, tt.msg, tt.expand, productAllowed...)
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
		_, err := ResolveLeafMask(mask("state"), p, productExpand, productAllowed...)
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
			assert.Equal(t, tt.want, MaskHas(m, tt.path))
		})
	}
}
