//go:build integration

// Package data 检查 data 压测的数据库物理边界。
package data

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/pkg/testutil"
)

// TestTDengineLimits 在临时数据库二分查找三个独立的边界。
// 行长度按 ts 8 字节、每个 VARCHAR 额外 2 字节计，三种探测都包含平台属性表的三个标签。
func TestTDengineLimits(t *testing.T) {
	ctx := t.Context()
	server, err := testutil.StartTDengine(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, server.Terminate(context.Background())) })
	cfg := tdx.DefaultConfig()
	cfg.Endpoints = []string{server.Endpoint}
	cfg.User, cfg.Password = testutil.TDengineUser, testutil.TDenginePassword
	c, err := tdx.Open(ctx, cfg, tdx.Deps{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, c.Close()) })
	_, err = c.EnsureDatabase(ctx, tdx.DatabaseOptions{
		Name: "limits", KeepDays: 30, DurationDays: 1,
		Replica: 1, CacheModel: tdx.CacheModelBoth,
	})
	require.NoError(t, err)
	for _, tc := range []struct {
		name              string
		floor, ceil, want int
		define            func(int) string
	}{
		{"row", tdx.RowBudgetBytes - 1, 128 << 10, 65531, rowDefinition},
		{"varchar", tdx.MaxVarcharLen, 128 << 10, 65517, func(size int) string { return fmt.Sprintf("v VARCHAR(%d)", size) }},
		{"columns", tdx.MaxColumns, 1 << 14, 4096, columnDefinition},
	} {
		t.Run(tc.name, func(t *testing.T) {
			check := func(n int) error {
				sql := fmt.Sprintf("CREATE STABLE limits.test_%s_%d (ts TIMESTAMP,%s) "+
					"TAGS (tenant_id VARCHAR(36),product_id VARCHAR(36),device_id VARCHAR(36))",
					tc.name, n, tc.define(n))
				_, err := c.DB().ExecContext(t.Context(), sql)
				if err != nil {
					_, ok := tdx.ServerCode(err)
					require.True(t, ok, "查询失败，不能当作边界: %v", err)
				}
				return err
			}
			require.NoError(t, check(tc.floor))
			require.Error(t, check(tc.ceil))
			lo, hi := tc.floor, tc.ceil
			for lo+1 < hi {
				mid := (lo + hi) / 2
				if check(mid) != nil {
					hi = mid
				} else {
					lo = mid
				}
			}
			require.Equal(t, tc.want, lo)
			t.Logf("%s 上限 %d，首个被拒值 %d", tc.name, lo, hi)
		})
	}
}

func rowDefinition(size int) string {
	var cols []string
	for rest := size - 8; rest > 0; {
		width := min(rest, tdx.MaxVarcharLen+2)
		if rest-width < 3 && rest > width {
			width -= 3
		}
		cols = append(cols, fmt.Sprintf("v%d VARCHAR(%d)", len(cols), width-2))
		rest -= width
	}
	return strings.Join(cols, ",")
}

func columnDefinition(n int) string {
	cols := make([]string, n-4)
	for i := range cols {
		cols[i] = fmt.Sprintf("c%d BOOL", i)
	}
	return strings.Join(cols, ",")
}
