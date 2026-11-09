package db

import (
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/db/dbtest"
)

// pgErr 构造指定 SQLSTATE 的服务端错误。
func pgErr(code string) error {
	return &pgconn.PgError{Code: code, Message: "test " + code}
}

// newTestDB 构造使用假驱动与假时钟的 DB；抖动取最大值，便于断言退避时长。
func newTestDB(t *testing.T, allowPlatform bool) (*DB, *dbtest.Driver, *clock.Fake) {
	t.Helper()
	cfg := validConfig()
	cfg.AllowPlatform = allowPlatform
	clk := clock.NewFake(testStart)
	fake := dbtest.New()
	d, err := newDB(fake.Open(), "test", cfg, clk)
	require.NoError(t, err)
	t.Cleanup(d.Close)
	d.jitter = func(n int64) int64 { return n - 1 }
	return d, fake, clk
}

// isScope 判断语句是否为 InTx 设置租户上下文的语句。
func isScope(sql string) bool { return strings.Contains(sql, "set_config('"+SettingTenantID+"'") }
