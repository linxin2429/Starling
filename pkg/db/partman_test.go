package db

import (
	"bytes"
	"context"
	"database/sql/driver"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db/dbtest"
)

// listColumns 是 listPartitionsSQL 返回的列。
var listColumns = []string{"relname", "attached", "inhdetachpending"}

// catalog 返回模拟系统目录查询的配置函数：返回 rows 描述的分区。
func catalog(rows ...[]driver.Value) func(f *dbtest.Driver) {
	return func(f *dbtest.Driver) { f.On(`pg_catalog\.pg_class`).Return(listColumns, rows...) }
}

// statements 返回除目录查询外执行的语句（DDL）。
func statements(f *dbtest.Driver) []string {
	var out []string
	for _, c := range f.Calls() {
		if !strings.Contains(c.SQL, "pg_catalog.pg_class") {
			out = append(out, c.SQL)
		}
	}
	return out
}

// 当前时间 2026-11-15：当前月 202611，预建到 202602。
var partmanNow = time.Date(2026, 11, 15, 8, 0, 0, 0, time.UTC)

// newTestPartman 构造使用假驱动的 Partman；setup 登记目录查询结果与语句错误。
func newTestPartman(t *testing.T, setup func(f *dbtest.Driver), specs ...PartitionSpec) (*Partman, *dbtest.Driver) {
	t.Helper()
	pm, fake, _ := newTestPartmanClock(t, setup, specs...)
	return pm, fake
}

// newTestPartmanClock 同 newTestPartman，并返回 partman 使用的假时钟。
func newTestPartmanClock(t *testing.T, setup func(f *dbtest.Driver), specs ...PartitionSpec,
) (*Partman, *dbtest.Driver, *clock.Fake) {
	t.Helper()
	d, fake, _ := newTestDB(t, false)
	if setup != nil {
		setup(fake)
	}
	clk := clock.NewFake(partmanNow)
	pm, err := NewPartman(d, specs, WithPartmanClock(clk))
	require.NoError(t, err)
	return pm, fake, clk
}

// countCalls 返回目录查询次数与 DDL 语句数。
func countCalls(f *dbtest.Driver) (queries, execs int) {
	execs = len(statements(f))
	return len(f.Calls()) - execs, execs
}

func TestPartmanPremakeOnEmpty(t *testing.T) {
	t.Parallel()
	pm, fake := newTestPartman(t, nil, PartitionSpec{Table: "audit_log"})
	reports, err := pm.Maintain(t.Context())
	require.NoError(t, err)
	require.Len(t, reports, 1)
	assert.Equal(t, []string{"audit_log_p202611", "audit_log_p202612", "audit_log_p202701", "audit_log_p202702"},
		reports[0].Created)
	assert.Equal(t, 3, reports[0].FuturePartitions)
	list := fake.Calls()[0]
	assert.Equal(t, []any{"audit_log", "", `^audit_log_p[0-9]{6}$`}, list.Args, "参数依次为父表、schema、名称模式")
	assert.Zero(t, list.Tx, "partman 不在事务中执行")
	stmts := statements(fake)
	require.Len(t, stmts, 4)
	assert.Equal(t, "CREATE TABLE audit_log_p202612 PARTITION OF audit_log FOR VALUES FROM "+
		"('2026-12-01 00:00:00+00') TO ('2027-01-01 00:00:00+00');\n", stmts[1])
	assert.InDelta(t, 4, testutil.ToFloat64(pm.metrics.created.WithLabelValues("audit_log")), 0)
	assert.InDelta(t, 3, testutil.ToFloat64(pm.metrics.future.WithLabelValues("audit_log")), 0)
	assert.InDelta(t, 1, testutil.ToFloat64(pm.metrics.runs.WithLabelValues("audit_log", "ok")), 0)
}

func TestPartmanSkipsExistingAndAppliesRLS(t *testing.T) {
	t.Parallel()
	pm, fake := newTestPartman(t, catalog(
		[]driver.Value{"audit_log_p202611", true, false},
		[]driver.Value{"audit_log_p202612", true, false},
		[]driver.Value{"audit_log_p999999", true, false}, // 非法月份，不属于 partman 管理
	), PartitionSpec{
		Table: "public.audit_log", PremakeMonths: 3, RLS: &RLSOptions{PlatformRole: "iam_platform"},
	})
	reports, err := pm.Maintain(t.Context())
	require.NoError(t, err)
	assert.Equal(t, []string{"audit_log_p202701", "audit_log_p202702"}, reports[0].Created)
	stmts := statements(fake)
	require.Len(t, stmts, 2)
	assert.True(t, strings.HasPrefix(stmts[0], "CREATE TABLE public.audit_log_p202701 PARTITION OF public.audit_log"))
	assert.Contains(t, stmts[0], "ALTER TABLE public.audit_log_p202701 FORCE ROW LEVEL SECURITY;")
	assert.Contains(t, stmts[0], "CREATE POLICY rls_audit_log_p202701_platform ON public.audit_log_p202701 TO iam_platform")
}

func TestPartmanGrants(t *testing.T) {
	t.Parallel()
	pm, fake := newTestPartman(t, catalog(
		[]driver.Value{"login_log_p202611", true, false}, []driver.Value{"login_log_p202612", true, false},
		[]driver.Value{"login_log_p202701", true, false},
	), PartitionSpec{
		Table: "login_log",
		Grants: []PartitionGrant{
			{Revoke: true, Privileges: []string{"update", " DELETE", "truncate"}, Role: "iam_app"},
			{Privileges: []string{"SELECT"}, Role: "iam_readonly"},
		},
	})
	_, err := pm.Maintain(t.Context())
	require.NoError(t, err)
	stmts := statements(fake)
	require.Len(t, stmts, 1)
	assert.Contains(t, stmts[0], "REVOKE UPDATE, DELETE, TRUNCATE ON login_log_p202702 FROM iam_app;")
	assert.Contains(t, stmts[0], "GRANT SELECT ON login_log_p202702 TO iam_readonly;")
}

func TestPartmanRetention(t *testing.T) {
	t.Parallel()
	var dropped []string
	pm, fake := newTestPartman(t, catalog(
		[]driver.Value{"audit_log_p202604", false, false}, // 已分离未删除的残留
		[]driver.Value{"audit_log_p202605", true, true},   // 上次 DETACH CONCURRENTLY 中断
		[]driver.Value{"audit_log_p202606", true, false},  // 需要分离并删除
		[]driver.Value{"audit_log_p202607", true, false},  // 上界 2026-08-01 晚于截止时间，保留
		[]driver.Value{"audit_log_p202611", true, false},
		[]driver.Value{"audit_log_p202612", true, false},
		[]driver.Value{"audit_log_p202701", true, false},
		[]driver.Value{"audit_log_p202702", true, false},
	), PartitionSpec{
		Table:     "audit_log",
		Retention: 120 * 24 * time.Hour, // 截止 2026-07-18
		BeforeDrop: func(_ context.Context, partition string) error {
			dropped = append(dropped, partition)
			return nil
		},
	})
	reports, err := pm.Maintain(t.Context())
	require.NoError(t, err)
	assert.Empty(t, reports[0].Created)
	assert.Equal(t, []string{"audit_log_p202604", "audit_log_p202605", "audit_log_p202606"}, reports[0].Dropped)
	assert.Equal(t, reports[0].Dropped, dropped)
	assert.Equal(t, []string{
		"DROP TABLE IF EXISTS audit_log_p202604",
		"ALTER TABLE audit_log DETACH PARTITION audit_log_p202605 FINALIZE",
		"DROP TABLE IF EXISTS audit_log_p202605",
		"ALTER TABLE audit_log DETACH PARTITION audit_log_p202606 CONCURRENTLY",
		"DROP TABLE IF EXISTS audit_log_p202606",
	}, statements(fake))
	assert.InDelta(t, 3, testutil.ToFloat64(pm.metrics.dropped.WithLabelValues("audit_log")), 0)
}

func TestPartmanErrors(t *testing.T) {
	t.Parallel()
	t.Run("list error", func(t *testing.T) {
		t.Parallel()
		pm, _ := newTestPartman(t, func(f *dbtest.Driver) { f.On(`pg_catalog`).Fail(pgErr("42P01")) },
			PartitionSpec{Table: "audit_log"})
		_, err := pm.Maintain(t.Context())
		require.ErrorContains(t, err, "列出分区")
		assert.InDelta(t, 1, testutil.ToFloat64(pm.metrics.runs.WithLabelValues("audit_log", "error")), 0)
	})
	t.Run("rows error", func(t *testing.T) {
		t.Parallel()
		pm, _ := newTestPartman(t, func(f *dbtest.Driver) {
			f.On(`pg_catalog`).Return(listColumns).RowsErr(errors.New("broken"))
		}, PartitionSpec{Table: "audit_log"})
		_, err := pm.Maintain(t.Context())
		require.ErrorContains(t, err, "broken")
	})
	t.Run("scan error", func(t *testing.T) {
		t.Parallel()
		pm, _ := newTestPartman(t, func(f *dbtest.Driver) {
			f.On(`pg_catalog`).Return([]string{"relname", "attached"}, []driver.Value{"audit_log_p202611", true})
		}, PartitionSpec{Table: "audit_log"})
		_, err := pm.Maintain(t.Context())
		require.ErrorContains(t, err, "读取分区")
	})
	t.Run("create race and failure", func(t *testing.T) {
		t.Parallel()
		pm, _ := newTestPartman(t, func(f *dbtest.Driver) {
			f.On(`p202611`).Fail(pgErr(SQLStateDuplicateTable)) // 其他实例已创建
			f.On(`p202612`).Fail(pgErr(SQLStateInsufficientPriv))
		}, PartitionSpec{Table: "audit_log"}, PartitionSpec{Table: "login_log"})
		reports, err := pm.Maintain(t.Context())
		require.ErrorContains(t, err, "创建分区 audit_log_p202612")
		assert.Equal(t, []string{"audit_log_p202701", "audit_log_p202702"}, reports[0].Created)
		assert.Equal(t, 2, reports[0].FuturePartitions)
		assert.Len(t, reports[1].Created, 2, "单表失败不影响其他表（login 的 p202611/p202612 同样命中错误规则）")
	})
	t.Run("drop failures", func(t *testing.T) {
		t.Parallel()
		pm, _ := newTestPartman(t, func(f *dbtest.Driver) {
			catalog([]driver.Value{"audit_log_p202601", true, false}, []driver.Value{"audit_log_p202602", false, false})(f)
			f.On(`DETACH`).Fail(pgErr(SQLStateLockNotAvailable))
		}, PartitionSpec{
			Table: "audit_log", Retention: 180 * 24 * time.Hour,
			BeforeDrop: func(context.Context, string) error { return errors.New("export failed") },
		})
		_, err := pm.Maintain(t.Context())
		require.ErrorContains(t, err, "分离分区 audit_log_p202601")
		require.ErrorContains(t, err, "export failed")
	})
	t.Run("drop exec failure", func(t *testing.T) {
		t.Parallel()
		pm, _ := newTestPartman(t, func(f *dbtest.Driver) {
			catalog([]driver.Value{"audit_log_p202601", false, false})(f)
			f.On(`^DROP`).Fail(pgErr("XX000"))
		}, PartitionSpec{Table: "audit_log", Retention: time.Hour})
		_, err := pm.Maintain(t.Context())
		require.ErrorContains(t, err, "删除分区 audit_log_p202601")
	})
	t.Run("bad rls options", func(t *testing.T) {
		t.Parallel()
		pm, _ := newTestPartman(t, nil, PartitionSpec{
			Table: "audit_log", RLS: &RLSOptions{TenantColumn: "Bad"},
		})
		_, err := pm.Maintain(t.Context())
		require.ErrorIs(t, err, ErrInvalidIdentifier)
	})
}

func TestNewPartmanValidation(t *testing.T) {
	tests := []struct {
		name  string
		specs []PartitionSpec
		want  string
	}{
		{"empty", nil, "至少需要一张"},
		{"bad table", []PartitionSpec{{Table: "Audit"}}, "标识符非法"},
		{"duplicate", []PartitionSpec{{Table: "a"}, {Table: "a"}}, "重复"},
		{"premake too small", []PartitionSpec{{Table: "a", PremakeMonths: 2}}, "premake_months"},
		{"premake too large", []PartitionSpec{{Table: "a", PremakeMonths: 25}}, "premake_months"},
		{"negative retention", []PartitionSpec{{Table: "a", Retention: -1}}, "retention"},
		{"bad grant role", []PartitionSpec{{Table: "a", Grants: []PartitionGrant{
			{Privileges: []string{"SELECT"}, Role: "App"},
		}}}, "标识符非法"},
		{"bad grant privilege", []PartitionSpec{{Table: "a", Grants: []PartitionGrant{
			{Privileges: []string{"ALL"}, Role: "app"},
		}}}, "不支持的表权限"},
		{"empty grant privileges", []PartitionSpec{{Table: "a", Grants: []PartitionGrant{{Role: "app"}}}}, "至少需要一项权限"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			d, _, _ := newTestDB(t, false)
			_, err := NewPartman(d, tt.specs)
			require.ErrorContains(t, err, tt.want)
		})
	}
	_, err := NewPartman(nil, []PartitionSpec{{Table: "a"}})
	require.ErrorContains(t, err, "需要数据库连接")
}

func TestPartitionName(t *testing.T) {
	t.Parallel()
	shanghai := time.FixedZone("UTC+8", 8*3600)
	// 北京时间 12 月 1 日 03:00 仍是 UTC 的 11 月。
	assert.Equal(t, "audit_log_p202611", PartitionName("audit_log", time.Date(2026, 12, 1, 3, 0, 0, 0, shanghai)))
	assert.Equal(t, "audit_log_p202612", PartitionName("audit_log", time.Date(2026, 12, 31, 23, 59, 0, 0, time.UTC)))
}

func TestPartmanRegister(t *testing.T) {
	t.Parallel()
	pm, _ := newTestPartman(t, nil, PartitionSpec{Table: "audit_log"})
	reg := prometheus.NewRegistry()
	require.NoError(t, pm.Register(reg))
	require.ErrorContains(t, pm.Register(reg), "注册 partman 指标")

	// 中途失败时回滚已注册的部分：冲突解除后可重新注册。
	pm2, _ := newTestPartman(t, nil, PartitionSpec{Table: "audit_log"})
	reg2 := prometheus.NewRegistry()
	fr := &failingRegisterer{Registerer: reg2, failAt: 4, err: errors.New("boom")}
	require.ErrorContains(t, pm2.Register(fr), "注册 partman 指标")
	assert.Equal(t, 3, fr.unregistered)
	require.NoError(t, pm2.Register(reg2))
}

func TestMaintainer(t *testing.T) {
	t.Parallel()
	pm, fake, clk := newTestPartmanClock(t, nil, PartitionSpec{Table: "audit_log"})
	var logs bytes.Buffer
	var mu sync.Mutex
	leader, checks := false, 0
	m, err := NewMaintainer(pm, time.Hour, slog.New(slog.NewJSONHandler(&lockedWriter{w: &logs, mu: &mu}, nil)),
		WithLeaderCheck(func(context.Context) bool {
			mu.Lock()
			defer mu.Unlock()
			checks++
			return leader
		}))
	require.NoError(t, err)
	assert.Equal(t, "db-partman", m.Name())

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- m.Run(ctx) }()

	// 非 leader：启动时的那一轮被跳过。定时器先于这一轮注册，须等它判断过身份再切换。
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return checks == 1 && clk.Waiters() > 0
	}, 5*time.Second, time.Millisecond)
	assert.Empty(t, fake.Calls())

	mu.Lock()
	leader = true
	mu.Unlock()
	clk.Advance(time.Hour)
	require.Eventually(t, func() bool {
		queries, execs := countCalls(fake)
		return queries == 1 && execs == 4
	}, 5*time.Second, time.Millisecond)

	fake.On(`pg_catalog`).Fail(errors.New("db down"))
	clk.Advance(time.Hour)
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return strings.Contains(logs.String(), "分区维护失败")
	}, 5*time.Second, time.Millisecond)

	cancel()
	require.NoError(t, <-done)
	mu.Lock()
	defer mu.Unlock()
	assert.Contains(t, logs.String(), "分区维护完成")
}

func TestMaintainerCanceledRunIsQuiet(t *testing.T) {
	t.Parallel()
	pm, _ := newTestPartman(t, func(f *dbtest.Driver) { f.On(`pg_catalog`).Fail(context.Canceled) },
		PartitionSpec{Table: "audit_log"})
	var logs bytes.Buffer
	m, err := NewMaintainer(pm, time.Minute, slog.New(slog.NewJSONHandler(&logs, nil)))
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	m.runOnce(ctx)
	assert.Empty(t, logs.String())
}

func TestNewMaintainerValidation(t *testing.T) {
	t.Parallel()
	pm, _ := newTestPartman(t, nil, PartitionSpec{Table: "audit_log"})
	_, err := NewMaintainer(nil, time.Minute, slog.Default())
	require.Error(t, err)
	_, err = NewMaintainer(pm, 0, slog.Default())
	require.Error(t, err)
}

// lockedWriter 让测试 goroutine 与组件 goroutine 安全地共享日志缓冲。
type lockedWriter struct {
	w  *bytes.Buffer
	mu *sync.Mutex
}

func (l *lockedWriter) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.w.Write(p)
}

func TestPartmanBeforeDetach(t *testing.T) {
	t.Parallel()
	unavailable := errors.New("依赖不可核验")
	var checked []time.Month
	pm, fake := newTestPartman(t, catalog(
		[]driver.Value{"records_p202601", false, false},
		[]driver.Value{"records_p202602", true, true},
		[]driver.Value{"records_p202603", true, false},
		[]driver.Value{"records_p202604", true, false},
		[]driver.Value{"records_p202605", true, false},
		[]driver.Value{"records_p202611", true, false},
	), PartitionSpec{
		Table:     "records",
		Retention: 120 * 24 * time.Hour,
		BeforeDetach: func(_ context.Context, start, end time.Time) (bool, error) {
			require.Equal(t, time.UTC, start.Location())
			require.Equal(t, 1, start.Day())
			require.Equal(t, start.AddDate(0, 1, 0), end)
			checked = append(checked, start.Month())
			if start.Month() == time.April {
				return true, unavailable
			}
			return start.Month() == time.May, nil
		},
	})
	reports, err := pm.Maintain(t.Context())
	require.ErrorIs(t, err, unavailable)
	assert.Equal(t, []time.Month{time.March, time.April, time.May}, checked)
	assert.Equal(t, []string{"records_p202601", "records_p202602", "records_p202605"}, reports[0].Dropped)
	sql := strings.Join(statements(fake), "\n")
	assert.NotContains(t, sql, "records_p202603")
	assert.NotContains(t, sql, "records_p202604")
}
