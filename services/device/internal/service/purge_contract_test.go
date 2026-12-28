package service

import (
	"testing"

	"buf.build/go/protovalidate"
	"github.com/stretchr/testify/require"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
)

// TestListTenantDeviceIDsValidation 验证清理分页边界与租户必填约束。
func TestListTenantDeviceIDsValidation(t *testing.T) {
	t.Parallel()
	const tenant = "019f0000-0000-7000-8000-000000000001"
	for _, tc := range []struct {
		name  string
		id    string
		size  int32
		valid bool
	}{
		{"默认", tenant, 0, true},
		{"单页上限", tenant, 1000, true},
		{"不能超过上限", tenant, 1001, false},
		{"不能负数", tenant, -1, false},
		{"缺少租户", "", 100, false},
		{"非法租户", "wrong", 100, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := protovalidate.Validate(&devicev1.ListTenantDeviceIdsRequest{TenantId: tc.id, PageSize: tc.size})
			if tc.valid {
				require.NoError(t, err)
				return
			}
			var violation *protovalidate.ValidationError
			require.ErrorAs(t, err, &violation)
		})
	}
}
