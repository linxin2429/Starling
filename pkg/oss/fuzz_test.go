package oss

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// FuzzCheckTenantKey：任意输入要么被拒绝（INVALID_ARGUMENT 或 TENANT_MISMATCH），要么得到的键
// 与输入一致、以本租户段开头、不含空段与相对路径段，并能由 TenantKey 按段重建。
func FuzzCheckTenantKey(f *testing.F) {
	prefix := testTenant.String()
	for _, seed := range []string{
		prefix + "/device/uploads/a.csv",
		prefix + "/../x",
		prefix + "//a",
		prefix + "/a/",
		prefix,
		"other/a",
		prefix + "/a b",
		prefix + "/" + strings.Repeat("a", 300),
		"",
		"/",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, raw string) {
		k, err := CheckTenantKey(testTenant, raw)
		if err != nil {
			code := errorx.CodeOf(err)
			require.True(t, code == errorx.CodeInvalidArgument ||
				code == errorx.CodePermissionDenied && errorx.IsReason(err, errorx.ReasonTenantMismatch), "%v", err)
			require.True(t, k.IsZero())
			return
		}
		require.Equal(t, raw, k.String())
		require.LessOrEqual(t, len(raw), maxKeyBytes)
		segments := strings.Split(raw, "/")
		require.Equal(t, prefix, segments[0])
		for _, s := range segments[1:] {
			require.NotEmpty(t, s)
			require.NotEqual(t, ".", s)
			require.NotEqual(t, "..", s)
		}
		rebuilt, err := TenantKey(testTenant, segments[1:]...)
		require.NoError(t, err)
		require.Equal(t, k, rebuilt)
	})
}
