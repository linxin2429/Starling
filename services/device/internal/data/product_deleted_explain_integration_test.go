//go:build integration

package data_test

import (
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/services/device/internal/data"
)

// 在单租户 100 万设备数据集上实测窗口加锁、空批复核和保留计数（PG-37）。

func TestProductDeletedExplain(t *testing.T) {
	if os.Getenv("IOT_DEVICE_EXPLAIN") != "1" {
		t.Skip("设置 IOT_DEVICE_EXPLAIN=1 运行（约数分钟，输出记入改动记录）")
	}
	e := newDeviceEnv(t)
	start := time.Now()
	explainSeed(t, e.admin)
	t.Logf("数据集写入与 ANALYZE 耗时 %s", time.Since(start).Round(time.Second))

	// 大租户的第 g 台设备创建于 2025-01-01 + g × 10s，产品为 g % 20：取最后 4000 台之后为窗口，产品 3 的窗口内有 200 台、
	// 窗口之前有约 4.98 万台
	base := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	since := base.Add(time.Duration(1000000-4000) * 10 * time.Second)
	cases := []struct {
		name            string
		tenant, product uuid.UUID
		since           time.Time
	}{
		{"大租户产品 3（5 万台，窗口内 200 台）", explainTenant, uuid.MustParse("40000000-0000-7000-8000-000000000003"), since},
		{
			"大租户产品 3（窗口已空）", explainTenant, uuid.MustParse("40000000-0000-7000-8000-000000000003"),
			base.Add(1000000 * 10 * time.Second),
		},
		{"大租户不存在的产品", explainTenant, uuid.MustParse("40000000-0000-7000-8000-000000000099"), since},
		// 小租户 7 的 2000 台都属于同一产品，创建于 2025-06-01 + g s（g 为全局序号）：取全部设备为保留设备
		{
			"小租户单产品（2000 台，全部在窗口之前）", explainSmall, uuid.MustParse("70000000-0000-7000-8000-000000000007"),
			time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		},
	}
	for _, c := range cases {
		window, remaining, retained, err := data.ExplainProductDeleted(t.Context(), e.db.App,
			c.tenant, c.product, c.since, 500)
		require.NoError(t, err, c.name)
		t.Logf("==== 窗口加锁：%s ====\n%s", c.name, window)
		t.Logf("==== 空批复核：%s ====\n%s", c.name, remaining)
		t.Logf("==== 保留设备计数：%s ====\n%s", c.name, retained)
	}
}
