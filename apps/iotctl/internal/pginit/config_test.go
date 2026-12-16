package pginit

import (
	"context"
	"crypto/rand"
	"errors"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPGConfig(t *testing.T) {
	t.Parallel()
	const dsn = "postgres://operator@pg/postgres?sslmode=verify-full"
	pw := rand.Text()
	valid := Config{DSN: dsn, Password: pw, AppPassword: rand.Text()}
	for _, svc := range strings.Fields("iam product device pki command scheduler rule alarm notify ota data asset edge video") {
		u, err := valid.validate(svc, true)
		require.NoError(t, err)
		assert.Equal(t, "/postgres", u.Path)
		c := valid.connection(*u, "iot_"+svc)
		assert.Contains(t, c.DSN, "/iot_"+svc+"?")
		assert.NotContains(t, c.DSN, pw)
		n := 4
		if svc == "pki" {
			n++
		}
		assert.Len(t, valid.roles(svc), n)
		assert.Equal(t, svc == "pki", strings.Contains(grantees(svc), "pki_importer"))
	}
	for _, svc := range []string{"", "apigw", "all", "pki/iam", "pki;"} {
		_, err := valid.validate(svc, true)
		assert.Error(t, err)
	}
	for _, bad := range []string{
		"", "%%", "postgres://pg/postgres", "postgres://operator@pg/other", "postgres://operator@pg/postgres",
		"postgres://operator:" + pw + "@pg/postgres?sslmode=verify-full", dsn + "&password=" + pw, dsn + "&sslmode=disable",
		dsn + "&host=other", dsn + "&options=ignored", dsn + "#frag", "postgres://operator@pg/postgres?sslmode=disable",
	} {
		c := valid
		c.DSN = bad
		_, err := c.validate("pki", true)
		require.Error(t, err)
		assert.NotContains(t, err.Error(), pw)
	}
	for _, tc := range []Config{
		{DSN: dsn},
		{DSN: dsn, Password: pw, AppPassword: pw},
		{DSN: dsn, Password: pw, ImporterPassword: rand.Text()},
		{DSN: dsn, Password: pw, ReadOnlyPassword: "SCRAM-SHA-256$" + pw},
		{DSN: dsn, Password: pw, PlatformPassword: "md5" + strings.Repeat("0", 32)},
		{DSN: dsn, Password: pw, MigratorPassword: pw + "\x00"},
	} {
		_, err := tc.validate("device", true)
		require.Error(t, err)
		assert.NotContains(t, err.Error(), pw)
	}
	require.Error(t, valid.ValidateFiles(func(key string) bool { return key == "PASSWORD_FILE" }))
	require.NoError(t, valid.ValidateFiles(func(key string) bool { return strings.HasSuffix(key, "_FILE") }))
	_, err := parseURL("postgres://operator@pg/postgres?sslmode=disable", false)
	require.NoError(t, err)
}

func TestPGErrors(t *testing.T) {
	t.Parallel()
	marker := rand.Text()
	for _, err := range []error{
		errors.New(marker), &pgconn.PgError{Code: "28000", Message: marker}, context.Canceled,
		context.DeadlineExceeded, conflict("数据库归属不符"),
	} {
		assert.NotContains(t, safeError(err).Error(), marker)
	}
	assert.ErrorIs(t, safeError(context.Canceled), context.Canceled)
	assert.ErrorIs(t, safeError(context.DeadlineExceeded), context.DeadlineExceeded)
	assert.ErrorContains(t, safeError(&pgconn.PgError{Code: "28000"}), "SQLSTATE 28000")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := Init(ctx, Config{DSN: "postgres://operator@localhost/postgres?sslmode=disable", Password: marker}, "pki", false)
	require.Error(t, err)
	assert.NotContains(t, err.Error(), marker)
}
