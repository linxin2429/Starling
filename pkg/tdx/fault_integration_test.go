//go:build integration

package tdx_test

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go/exec"

	"github.com/linxin2429/Starling/pkg/tdx"
	"github.com/linxin2429/Starling/pkg/testutil"
)

func inside(t *testing.T, node *testutil.TDengine, script string) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	code, out, err := node.Container.Exec(ctx, []string{"sh", "-ec", script}, exec.Multiplexed())
	require.NoError(t, err)
	b, err := io.ReadAll(out)
	require.NoError(t, err)
	require.Zero(t, code, string(b))
	return strings.TrimSpace(string(b))
}

// stopProcess 只向测试容器中的指定进程发信号，失败清理时也要恢复，确保客户端关闭不会卡在驱动中。
func stopProcess(t *testing.T, node *testutil.TDengine, process string) func() {
	t.Helper()
	pids := "$(pidof " + process + ")"
	inside(t, node, "kill -STOP "+pids)
	resume := sync.OnceFunc(func() { inside(t, node, "kill -CONT "+pids) })
	t.Cleanup(resume)
	return resume
}

func TestLazyOpenAndDeadline(t *testing.T) {
	ctx := t.Context()
	cfg := testConfig(tdNode.Endpoint)
	cfg.MaxOpenConns, cfg.MaxIdleConns = 1, 1
	resume := stopProcess(t, tdNode, "taosd")
	deadline, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	c, err := tdx.Open(deadline, cfg, tdx.Deps{}, tdx.WithLazyConnect())
	cancel()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, c.Close()) })
	require.Zero(t, c.DB().Stats().OpenConnections)
	resume()
	require.NoError(t, c.ServerStatus(ctx))
	conn, err := c.DB().Conn(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, c.DB().Stats().InUse)
	require.NoError(t, c.ServerStatus(ctx), "查询池占满时仍能探测")
	require.NoError(t, conn.Close())

	_, db := newClient(t, nil)
	now := time.Now()
	q := tdx.NewQuery(db, "absent").Select(tdx.Col("ts")).Tenant(tenantID).TimeRange(now.Add(-time.Minute), now).Limit(1)
	scan := func(*sql.Rows) (int, error) { return 0, nil }
	_, _, err = tdx.QueryRows(ctx, c, q, scan)
	require.ErrorIs(t, err, tdx.ErrTableNotFound)

	resume = stopProcess(t, tdNode, "taosadapter")
	deadline, cancel = context.WithTimeout(ctx, 200*time.Millisecond)
	limit, _ := deadline.Deadline()
	_, done, err := tdx.QueryRows(deadline, c, q, scan)
	lag := time.Since(limit)
	cancel()
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Less(t, lag, 100*time.Millisecond)
	t.Logf("QueryRows 截止后 %s 返回", lag)
	require.Equal(t, 1, c.DB().Stats().InUse)
	select {
	case <-done:
		t.Fatal("驱动仍被冻结，不能提前释放名额")
	default:
	}
	deadline, cancel = context.WithTimeout(ctx, 200*time.Millisecond)
	probing, err := c.ServerStatusWithDone(deadline)
	cancel()
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.ErrorIs(t, c.ServerStatus(ctx), tdx.ErrUnavailable)
	resume()
	for _, d := range []<-chan struct{}{done, probing} {
		select {
		case <-d:
		case <-time.After(10 * time.Second):
			t.Fatal("适配器恢复后查询未退出")
		}
	}
	require.Zero(t, c.DB().Stats().InUse)
	require.NoError(t, c.ServerStatus(ctx))
	_, _, err = tdx.QueryRows(ctx, c, q, scan)
	require.ErrorIs(t, err, tdx.ErrTableNotFound)
	require.NoError(t, c.Close())
	require.Zero(t, c.DB().Stats().OpenConnections)
}

func TestDataDiskPressure(t *testing.T) {
	ctx := t.Context()
	node, err := testutil.StartTDengine(ctx, testutil.WithTDengineDataTmpfs(2176))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, node.Terminate(context.Background())) })
	cfg := testConfig(node.Endpoint)
	cfg.WriteRetries = 0
	c, db := newClientWithConfig(t, nil, cfg)
	_, err = c.EnsureSuperTable(ctx, propTable(db))
	require.NoError(t, err)
	dev := newDevice(t, "p")
	b := &tdx.Batch{
		DB: db, STable: "prop_p1", Kind: "prop", Columns: []string{"ts", "c_temp"},
		TagNames: []string{"tenant_id", "product_id", "device_id"},
		Tables:   []tdx.TableRows{{Name: dev.table, Tags: dev.tags, Rows: [][]any{{time.Now(), 1.0}}}},
	}
	_, err = c.WriteBatch(ctx, b)
	require.NoError(t, err)
	// 3.4.3.9 的 minimalDataDirGB 为 2。只在这个私有、限额 2176 MiB 的 tmpfs 内保留 192 MiB，
	// 将剩余空间降到阈值以下，仍留出足够空间写元数据，不写宿主机磁盘。
	inside(t, node, `cd /var/lib/taos
test "$(stat -f -c %T .)" = tmpfs
test "$(df -B1 --output=size . | tail -1)" -eq 2281701376
fallocate -l 192M .test-pressure`)
	release := sync.OnceFunc(func() { inside(t, node, "rm /var/lib/taos/.test-pressure") })
	t.Cleanup(release)
	require.EventuallyWithT(t, func(tt *assert.CollectT) {
		_, err := c.WriteBatch(ctx, b)
		code, ok := tdx.ServerCode(err)
		require.True(tt, ok, "期望空间不足，收到 %v", err)
		require.Equal(tt, int32(0x012e), code)
		require.ErrorIs(tt, err, tdx.ErrUnavailable)
	}, 30*time.Second, 500*time.Millisecond)
	require.NoError(t, c.ServerStatus(ctx))
	release()
	require.EventuallyWithT(t, func(tt *assert.CollectT) {
		res, err := c.WriteBatch(ctx, b)
		require.NoError(tt, err)
		require.Equal(tt, 1, res.Affected)
	}, 30*time.Second, 500*time.Millisecond)
}

func TestStatementAffinity(t *testing.T) {
	ctx := t.Context()
	cfg := testConfig(tdNode.Endpoint)
	cfg.WriteConnsPerDB, cfg.MaxStmtsPerConn = 16, 256
	reg := prometheus.NewRegistry()
	c, db := newClientWithConfig(t, reg, cfg)
	st := tdx.SuperTable{DB: db, Name: "prop_p2", Tags: deviceTags(), Columns: []tdx.Column{{Name: "ts", Type: tdx.TypeTimestamp}}}
	for i := range 10 {
		st.Columns = append(st.Columns, tdx.Column{Name: fmt.Sprintf("c%d", i), Type: tdx.TypeInt})
	}
	_, err := c.EnsureSuperTable(ctx, st)
	require.NoError(t, err)
	threads := func() int {
		n, err := strconv.Atoi(inside(t, tdNode, `awk '/^Threads:/{print $2}' /proc/$(pidof taosadapter)/status`))
		require.NoError(t, err)
		return n
	}
	before := threads()
	// 用 10 列的非空子集生成 1000 条真正不同的 SQL，复用同一子表，避免把建表开销计入。
	dev := newDevice(t, "p")
	base := time.Now().Add(-time.Minute)
	const count = 1000
	for round := range 2 {
		for mask := 1; mask <= count; mask++ {
			columns := []string{"ts"}
			row := []any{base.Add(time.Duration(mask) * time.Millisecond)}
			for bit := range 10 {
				if mask&(1<<bit) != 0 {
					columns = append(columns, st.Columns[bit+1].Name)
					row = append(row, round)
				}
			}
			res, err := c.WriteBatch(ctx, &tdx.Batch{
				DB: db, STable: st.Name, Kind: "prop", TagNames: []string{"tenant_id", "product_id", "device_id"},
				Columns: columns, Tables: []tdx.TableRows{{Name: dev.table, Tags: dev.tags, Rows: [][]any{row}}},
			})
			require.NoError(t, err)
			require.Equal(t, 1, res.Affected)
		}
		delta := threads() - before
		t.Logf("第 %d 轮，1000 条 SQL，16 个会话，taosAdapter 新增 %d 个线程", round+1, delta)
		require.LessOrEqual(t, delta, count*12/10)
		require.InDelta(t, count, metricValue(t, reg, "iot_tdx_stmt_prepare_total"), 0)
	}
	require.InDelta(t, 2*count, metricValue(t, reg, "iot_tdx_stmt_cache_total"), 0)
}
