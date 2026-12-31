//go:build integration

package data_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	promtestutil "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/services/iam/conf"
	"github.com/linxin2429/Starling/services/iam/internal/data"
	"github.com/linxin2429/Starling/services/iam/internal/testutil"
)

// partmanITFuture 断言三张分区表的未来分区数。
func partmanITFuture(t *testing.T, reg *prometheus.Registry, audit, login int) {
	t.Helper()
	const name = "iot_db_partman_future_partitions"
	want := fmt.Sprintf(`# HELP %[1]s 已挂载的未来分区数（不含当前月），少于 2 时告警（PG-59）。
# TYPE %[1]s gauge
%[1]s{table="audit_log"} %[2]d
%[1]s{table="login_log"} %[3]d
%[1]s{table="log_seal"} %[2]d
`, name, audit, login)
	require.NoError(t, promtestutil.GatherAndCompare(reg, strings.NewReader(want), name))
}

// partmanITExists 返回分区表是否存在。
func partmanITExists(t *testing.T, d *testutil.DB, name string) bool {
	t.Helper()
	var n int64
	require.NoError(t, d.Migrator.Conn(context.Background()).
		Raw("SELECT count(*) FROM pg_catalog.pg_class WHERE relname = ?", name).Row().Scan(&n))
	return n > 0
}

// partmanITRun 以 pool 与时钟 clk 对配置的分区表执行一轮维护，指标注册到 reg。
func partmanITRun(t *testing.T, pool *db.DB, specs []db.PartitionSpec, clk clock.Clock, reg *prometheus.Registry,
) ([]db.TableReport, error) {
	t.Helper()
	pm, err := db.NewPartman(pool, specs, db.WithPartmanClock(clk))
	require.NoError(t, err)
	require.NoError(t, pm.Register(reg))
	return pm.Maintain(context.Background())
}

// TestPartitionRetention 验证 audit_log 与 login_log 各自使用配置的保留期（默认 365 天与 180 天）删除过期分区，保留期内的
// 分区保留（设计第 8.2 节「分区与保留」）。
func TestPartitionRetention(t *testing.T) {
	clk := clock.NewFake(testNow) // 2026-11-15：已建 2026-11～2027-02 的分区
	d := testutil.NewDB(t, pg, clk)
	cfg := conf.DefaultConfig()
	specs := data.PartitionSpecs(d.Roles, cfg.Audit.Retention, cfg.LoginLog.Retention)

	// 2027-06-05：login_log 的截止时间为 2026-12-07，2026-11 分区（上界 12-01）过期；audit_log 的截止时间为 2026-06-05，不删。
	clk.Set(time.Date(2027, 6, 5, 0, 0, 0, 0, time.UTC))
	reg := prometheus.NewRegistry()
	reps, err := partmanITRun(t, d.Migrator, specs, clk, reg)
	require.NoError(t, err)
	require.Len(t, reps, 3)
	assert.Empty(t, reps[0].Dropped)
	assert.Empty(t, reps[2].Dropped)
	assert.Equal(t, []string{"login_log_p202611"}, reps[1].Dropped)
	assert.False(t, partmanITExists(t, d, "login_log_p202611"))
	assert.True(t, partmanITExists(t, d, "login_log_p202612"), "保留期内的分区保留")
	assert.True(t, partmanITExists(t, d, "audit_log_p202611"))
	partmanITFuture(t, reg, 3, 3)

	// 2027-12-05：audit_log 的截止时间为 2026-12-05，2026-11 分区过期，2026-12 分区（上界 2027-01-01）保留。
	clk.Set(time.Date(2027, 12, 5, 0, 0, 0, 0, time.UTC))
	reps, err = partmanITRun(t, d.Migrator, specs, clk, prometheus.NewRegistry())
	require.NoError(t, err)
	assert.Equal(t, []string{"audit_log_p202611"}, reps[0].Dropped)
	assert.Equal(t, []string{"log_seal_p202611"}, reps[2].Dropped)
	assert.False(t, partmanITExists(t, d, "audit_log_p202611"))
	assert.True(t, partmanITExists(t, d, "audit_log_p202612"))
	assert.False(t, partmanITExists(t, d, "login_log_p202612"), "login_log 截止时间为 2027-06-08")
}

// TestPartitionShortageMetric 验证分区维护失败（应用账号没有 DDL 权限）时未来分区数随时间下降，推进 3 个月后
// iot_db_partman_future_partitions < 2，满足告警 IotIamPartitionShortage 的触发条件。
func TestPartitionShortageMetric(t *testing.T) {
	clk := clock.NewFake(testNow) // 已建 2026-11～2027-02 的分区
	d := testutil.NewDB(t, pg, clk)
	cfg := conf.DefaultConfig()
	specs := data.PartitionSpecs(d.Roles, cfg.Audit.Retention, cfg.LoginLog.Retention)
	reg := prometheus.NewRegistry()
	pm, err := db.NewPartman(d.App, specs, db.WithPartmanClock(clk))
	require.NoError(t, err)
	require.NoError(t, pm.Register(reg))

	clk.Advance(31 * 24 * time.Hour) // 2026-12：缺 2027-03，建分区失败，但仍有 2 个未来分区
	_, err = pm.Maintain(context.Background())
	require.Error(t, err, "应用账号没有建分区的权限")
	partmanITFuture(t, reg, 2, 2)

	clk.Set(testNow.AddDate(0, 3, 0)) // 2027-02：没有未来分区
	reps, err := pm.Maintain(context.Background())
	require.Error(t, err)
	for _, rep := range reps {
		assert.Less(t, rep.FuturePartitions, 2, rep.Table)
	}
	partmanITFuture(t, reg, 0, 0)
}
