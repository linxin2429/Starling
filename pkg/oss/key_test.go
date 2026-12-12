package oss

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
)

var testTenant = uuid.MustParse("0193a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b")

func TestTenantKey(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		tenant   uuid.UUID
		segments []string
		want     string
	}{
		{
			name: "多段", tenant: testTenant, segments: []string{"device", "uploads", "x_1-2.csv"},
			want: testTenant.String() + "/device/uploads/x_1-2.csv",
		},
		{name: "一段", tenant: testTenant, segments: []string{"a"}, want: testTenant.String() + "/a"},
		{name: "零值租户", tenant: uuid.Nil, segments: []string{"a"}},
		{name: "没有段", tenant: testTenant},
		{name: "空段", tenant: testTenant, segments: []string{"a", ""}},
		{name: "当前目录", tenant: testTenant, segments: []string{"."}},
		{name: "上级目录", tenant: testTenant, segments: []string{".."}},
		{name: "段内斜杠", tenant: testTenant, segments: []string{"a/b"}},
		{name: "非法字符", tenant: testTenant, segments: []string{"a b"}},
		{name: "非 ASCII", tenant: testTenant, segments: []string{"设备"}},
		{name: "单段过长", tenant: testTenant, segments: []string{strings.Repeat("a", 256)}},
		{
			name: "单段上限", tenant: testTenant, segments: []string{strings.Repeat("a", 255)},
			want: testTenant.String() + "/" + strings.Repeat("a", 255),
		},
		{name: "总长过长", tenant: testTenant, segments: []string{
			strings.Repeat("a", 255), strings.Repeat("b", 255), strings.Repeat("c", 255), strings.Repeat("d", 255),
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			k, err := TenantKey(tt.tenant, tt.segments...)
			if tt.want == "" {
				require.Error(t, err)
				assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
				assert.True(t, k.IsZero())
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, k.String())
			assert.Equal(t, tt.tenant, k.Tenant())
			assert.False(t, k.IsZero())
		})
	}
}

func TestCheckTenantKey(t *testing.T) {
	t.Parallel()
	other := uuid.MustParse("0193a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5c")
	prefix := testTenant.String()
	tests := []struct {
		name     string
		tenant   uuid.UUID
		key      string
		wantCode errorx.Code
	}{
		{name: "合法", tenant: testTenant, key: prefix + "/device/exports/t/devices.csv", wantCode: errorx.CodeOK},
		{name: "他租户", tenant: other, key: prefix + "/a.csv", wantCode: errorx.CodePermissionDenied},
		{name: "租户大写", tenant: testTenant, key: strings.ToUpper(prefix) + "/a", wantCode: errorx.CodePermissionDenied},
		{name: "前缀相同但不是整段", tenant: testTenant, key: prefix + "x/a", wantCode: errorx.CodePermissionDenied},
		{name: "只有租户", tenant: testTenant, key: prefix + "/", wantCode: errorx.CodeInvalidArgument},
		{name: "没有斜杠", tenant: testTenant, key: prefix, wantCode: errorx.CodeInvalidArgument},
		{name: "跳出租户", tenant: testTenant, key: prefix + "/../" + other.String() + "/a", wantCode: errorx.CodeInvalidArgument},
		{name: "双斜杠", tenant: testTenant, key: prefix + "//a", wantCode: errorx.CodeInvalidArgument},
		{name: "结尾斜杠", tenant: testTenant, key: prefix + "/a/", wantCode: errorx.CodeInvalidArgument},
		{name: "零值租户", tenant: uuid.Nil, key: uuid.Nil.String() + "/a", wantCode: errorx.CodeInvalidArgument},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			k, err := CheckTenantKey(tt.tenant, tt.key)
			assert.Equal(t, tt.wantCode, errorx.CodeOf(err))
			if err == nil {
				assert.Equal(t, tt.key, k.String())
				assert.Equal(t, tt.tenant, k.Tenant())
			}
			if tt.wantCode == errorx.CodePermissionDenied {
				assert.True(t, errorx.IsReason(err, errorx.ReasonTenantMismatch))
			}
		})
	}
}

func TestKeyLogValue(t *testing.T) {
	t.Parallel()
	k, err := TenantKey(testTenant, "device", "uploads", "secret-name.csv")
	require.NoError(t, err)
	var buf bytes.Buffer
	slog.New(slog.NewJSONHandler(&buf, nil)).Info("x", "key", k, "zero", Key{})
	assert.NotContains(t, buf.String(), "secret-name", "日志不含对象键（LOG-50）")
	assert.Contains(t, buf.String(), testTenant.String()+"/[REDACTED]")
	assert.Contains(t, buf.String(), `"zero":""`)
}
