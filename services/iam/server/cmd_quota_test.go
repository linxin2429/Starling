package server

import (
	"bytes"
	"io"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/quota"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

func TestParseQuotaPreserve(t *testing.T) {
	t.Parallel()
	const cutoff = "2026-12-31T08:00:00.000001+08:00"
	in, err := parseQuotaPreserve(cutoff, []string{"users_per_tenant=20000", "products_per_tenant=1100"}, true)
	require.NoError(t, err)
	require.True(t, in.DryRun)
	require.True(t, in.Before.Equal(time.Date(2026, 12, 31, 0, 0, 0, 1000, time.UTC)))
	require.Equal(t, map[string]int64{quota.UsersPerTenant: 20000, quota.ProductsPerTenant: 1100}, in.Set)
	for _, before := range []string{"", "2026-12-31", "2026-12-31T00:00:00"} {
		_, err = parseQuotaPreserve(before, nil, false)
		require.ErrorContains(t, err, "--before")
	}
	for _, values := range [][]string{
		{"users_per_tenant"},
		{"=10"},
		{"users_per_tenant=1.5"},
		{"users_per_tenant=9223372036854775808"},
		{"users_per_tenant=1", "users_per_tenant=2"},
	} {
		_, err = parseQuotaPreserve(cutoff, values, false)
		require.ErrorContains(t, err, "--set")
	}
}

func TestPrintQuotaReport(t *testing.T) {
	t.Parallel()
	id := uuid.Must(uuid.NewV7())
	result := biz.QuotaReport{
		TenantID: id, Added: []string{quota.UsersPerTenant, quota.ProductsPerTenant},
		Excess: []biz.QuotaExcess{{Key: quota.AppsPerTenant, Used: 53, Limit: 50}},
	}
	var out bytes.Buffer
	require.NoError(t, printQuotaReport(&out, result, true))
	require.Equal(t, "tenant_id="+id.String()+" would_add=users_per_tenant,products_per_tenant\n"+
		"tenant_id="+id.String()+" over=apps_per_tenant used=53 limit=50\n", out.String())
	r, w := io.Pipe()
	require.NoError(t, r.Close())
	defer w.Close()
	require.ErrorIs(t, printQuotaReport(w, result, false), io.ErrClosedPipe)
	result.Added = nil
	require.ErrorIs(t, printQuotaReport(w, result, true), io.ErrClosedPipe)
}
