package pginit

import (
	"context"
	"crypto/rand"
	"errors"
	"strings"
	"testing"
	"time"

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
		assert.Equal(t, []time.Duration{5 * time.Second, 2 * time.Second, 30 * time.Second},
			[]time.Duration{c.StatementTimeout, c.LockTimeout, c.IdleInTxTimeout}, "管理账号没有角色级超时")
		n := 4
		purge := svc != "asset" && svc != "edge" && svc != "video"
		if purge {
			n++
		}
		if svc == "pki" || svc == "data" {
			n++
		}
		assert.Len(t, valid.roles(svc), n)
		assert.Equal(t, purge, strings.Contains(grantees(svc), svc+"_purge"))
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
		{DSN: dsn, Password: pw, PurgePassword: pw},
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
	valid.PurgePassword = rand.Text()
	require.ErrorContains(t, valid.ValidateFiles(func(key string) bool { return key != "PURGE_PASSWORD_FILE" }), "PURGE_PASSWORD_FILE")
	require.ErrorContains(t, valid.validateRoles("edge", true), "清理账号")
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

func TestP3Roles(t *testing.T) {
	t.Parallel()
	c := Config{DSN: "postgres://operator@pg/postgres?sslmode=verify-full", Password: rand.Text(), SinkPassword: rand.Text()}
	for _, bad := range []string{"", "app", "confirmed", "-bad", "group_1", "A", "x;revoke", strings.Repeat("a", 32)} {
		c.SinkGroup = bad
		_, err := c.validate("rule", false)
		require.ErrorContains(t, err, "sink_group")
	}
	c.SinkGroup = "group-1"
	require.Error(t, c.validateRoles("device", false))
	require.NoError(t, c.validateRoles("rule", true))
	require.Equal(t, "sink_group_1", c.roles("rule")[4].suffix)
	require.ErrorContains(t, c.ValidateFiles(func(k string) bool { return k != "SINK_PASSWORD_FILE" }), "SINK_PASSWORD_FILE")
	c.WriterPassword, c.SinkPassword, c.SinkGroup = c.Password, "", ""
	require.Error(t, c.validateRoles("data", true))
	require.Error(t, c.validateRoles("rule", false))
	c.WriterPassword = rand.Text()
	require.NoError(t, c.validateRoles("data", true))
	require.Equal(t, "writer_app", c.roles("data")[4].suffix)
	require.ErrorContains(t, c.ValidateFiles(func(k string) bool { return k != "WRITER_PASSWORD_FILE" }), "WRITER_PASSWORD_FILE")
}
