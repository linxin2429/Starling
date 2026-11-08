package db

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEnableRLS(t *testing.T) {
	t.Parallel()
	got, err := EnableRLS("device", RLSOptions{})
	require.NoError(t, err)
	want := `ALTER TABLE device ENABLE ROW LEVEL SECURITY;
ALTER TABLE device FORCE ROW LEVEL SECURITY;
CREATE POLICY rls_device_tenant ON device
    USING (tenant_id = current_setting('app.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('app.tenant_id')::uuid);
`
	assert.Equal(t, want, got)
}

func TestEnableRLSWithPlatformRole(t *testing.T) {
	t.Parallel()
	got, err := EnableRLS("public.audit_log", RLSOptions{TenantColumn: "org_tenant_id", PlatformRole: "iam_platform"})
	require.NoError(t, err)
	assert.Contains(t, got, "ALTER TABLE public.audit_log FORCE ROW LEVEL SECURITY;")
	assert.Contains(t, got, "CREATE POLICY rls_audit_log_tenant ON public.audit_log")
	assert.Contains(t, got, "USING (org_tenant_id = current_setting('app.tenant_id')::uuid)")
	assert.Contains(t, got, `CREATE POLICY rls_audit_log_platform ON public.audit_log TO iam_platform
    USING (current_setting('app.bypass_rls', true) = 'on')
    WITH CHECK (current_setting('app.bypass_rls', true) = 'on');`)
	assert.NotContains(t, got, "current_setting('app.tenant_id', true)", "租户策略必须 fail closed（PG-23）")
}

func TestEnableRLSInvalid(t *testing.T) {
	long := strings.Repeat("a", 52) // rls_ + 52 + _platform = 65 字节，超过 63
	tests := []struct {
		name  string
		table string
		opts  RLSOptions
	}{
		{"empty table", "", RLSOptions{}},
		{"upper case", "Device", RLSOptions{}},
		{"injection", "device; DROP TABLE x", RLSOptions{}},
		{"bad schema", "Bad.device", RLSOptions{}},
		{"bad column", "device", RLSOptions{TenantColumn: "tenant-id"}},
		{"bad role", "device", RLSOptions{PlatformRole: "role x"}},
		{"policy too long", strings.Repeat("b", 56), RLSOptions{}},
		{"platform policy too long", long, RLSOptions{PlatformRole: "p"}},
		{"identifier too long", strings.Repeat("c", 64), RLSOptions{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := EnableRLS(tt.table, tt.opts)
			require.ErrorIs(t, err, ErrInvalidIdentifier)
		})
	}
}

func TestDisableRLS(t *testing.T) {
	t.Parallel()
	got, err := DisableRLS("device")
	require.NoError(t, err)
	assert.Equal(t, `DROP POLICY IF EXISTS rls_device_platform ON device;
DROP POLICY IF EXISTS rls_device_tenant ON device;
ALTER TABLE device NO FORCE ROW LEVEL SECURITY;
ALTER TABLE device DISABLE ROW LEVEL SECURITY;
`, got)
	_, err = DisableRLS("Device")
	require.ErrorIs(t, err, ErrInvalidIdentifier)
}
