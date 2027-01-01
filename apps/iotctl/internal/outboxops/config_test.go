package outboxops

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
)

func TestScope(t *testing.T) {
	t.Parallel()
	tenant, id := idgen.New(), idgen.New()
	for _, svc := range []string{"iam", "product", "device", "pki", "command", "scheduler", "data", "rule", "alarm", "notify", "ota"} {
		r := Request{Service: svc, TenantID: tenant.String(), IDs: []string{strings.ToUpper(id.String())}}
		ids, err := r.validate()
		require.NoError(t, err)
		require.Len(t, ids, 1)
		assert.Equal(t, id, ids[0])
		r = Request{Service: svc, Platform: true, All: true, Execute: true, Operator: "on-call_1.ops"}
		ids, err = r.validate()
		require.NoError(t, err)
		assert.Empty(t, ids)
	}
	for _, bad := range []string{"", "all", "apigw", "iam,product", "DEVICE", "device;"} {
		_, err := (Request{Service: bad, Platform: true, All: true}).validate()
		assert.ErrorContains(t, err, "--service")
	}
	for _, ids := range [][]string{
		nil,
		{""},
		{" "},
		{id.String(), ""},
		{" " + id.String()},
		{idgen.Compact(id)},
		{"00000000-0000-0000-0000-000000000000"},
		{"00000000-0000-4000-8000-000000000001"},
		{"00000000-0000-7000-0000-000000000001"},
		{id.String(), strings.ToUpper(id.String())},
		make([]string, maxBatch+1),
	} {
		_, err := (Request{Service: "iam", TenantID: tenant.String(), IDs: ids}).validate()
		assert.Error(t, err)
	}
	for _, bad := range []string{"", "-ops", "a\nb", "op@org", strings.Repeat("x", 65)} {
		r := Request{Service: "device", Platform: true, All: true, Execute: true, Operator: bad}
		_, err := r.validate()
		assert.ErrorContains(t, err, "--operator")
	}
}

func TestConnection(t *testing.T) {
	t.Parallel()
	pw := rand.Text()
	const dsn = "postgres://device_app@pg:5432/iot_device?sslmode=verify-full"
	cfg, err := (Config{DSN: dsn, Password: pw}).connection("device", true)
	require.NoError(t, err)
	assert.Equal(t, pw, cfg.Password)
	assert.Equal(t, dsn, cfg.DSN)
	assert.EqualValues(t, 1, cfg.MaxConns)
	assert.False(t, cfg.AllowPlatform)
	for _, bad := range []string{
		"", "not-a-url", dsn + "&user=postgres", dsn + "&dbname=iot_iam", dsn + "&options=-crole=postgres",
		dsn + "&password=" + pw, dsn + "&sslmode=disable", dsn + "#frag",
		"postgres://device_app:" + pw + "@pg/iot_device?sslmode=verify-full",
		"postgresql://device_app@pg/iot_iam?sslmode=verify-full",
		"postgresql://device_app@pg/iot_device?sslmode=require",
		"postgresql://device_app@pg/iot_device",
	} {
		_, err := (Config{DSN: bad, Password: pw}).connection("device", true)
		require.Error(t, err)
		assert.NotContains(t, err.Error(), pw)
	}
	for _, role := range []string{"postgres", "device_platform", "device_migrator", "device_ro", "iam_app"} {
		url := strings.Replace(dsn, "device_app", role, 1)
		_, err := (Config{DSN: url, Password: pw}).connection("device", true)
		assert.ErrorContains(t, err, "device_app")
	}
	for _, bad := range []string{"", " ", pw + "\x00"} {
		_, err := (Config{DSN: dsn, Password: bad}).connection("device", true)
		assert.ErrorContains(t, err, "PASSWORD_FILE")
	}
}

func TestSafeFailure(t *testing.T) {
	t.Parallel()
	marker := rand.Text()
	for _, err := range []error{
		errors.New(marker), &pgconn.PgError{Code: marker}, &pgconn.PgError{Code: "28000", Message: marker},
	} {
		assert.NotContains(t, safeError(err).Error(), marker)
	}
	assert.ErrorContains(t, safeError(&pgconn.PgError{Code: "42501"}), "SQLSTATE 42501")
	assert.ErrorIs(t, safeError(context.Canceled), context.Canceled)
	assert.ErrorIs(t, safeError(context.DeadlineExceeded), context.DeadlineExceeded)
	assert.EqualError(t, safeError(fmt.Errorf("wrapped: %w", rejected("拒绝"))), "拒绝")
	require.NoError(t, restore(t.Context(), nil, nil), "零匹配时不能调用底层全量恢复")
	req := Request{Service: "iam", Platform: true, All: true}
	invalid := Config{DSN: "postgres://iam_app@localhost/iot_iam?sslmode=" + marker, Password: marker}
	_, err := Run(t.Context(), invalid, req, false)
	require.ErrorContains(t, err, "打开服务库")
	assert.NotContains(t, err.Error(), marker)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = Run(ctx, Config{DSN: "postgres://iam_app@localhost/iot_iam?sslmode=disable", Password: marker}, req, false)
	require.Error(t, err)
	assert.NotContains(t, err.Error(), marker)
}
