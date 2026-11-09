package db

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/clock"
)

// fakeCatalog 模拟 partman 用到的系统目录查询与 DDL 执行。
type fakeCatalog struct {
	mu       sync.Mutex
	rows     [][]any
	queryErr error
	rowsErr  error
	execErr  func(sql string) error
	execs    []string
	queries  int
}

func (f *fakeCatalog) Exec(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.execs = append(f.execs, sql)
	if f.execErr != nil {
		if err := f.execErr(sql); err != nil {
			return pgconn.CommandTag{}, err
		}
	}
	return pgconn.NewCommandTag("OK"), nil
}

func (f *fakeCatalog) Query(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.queries++
	if f.queryErr != nil {
		return nil, f.queryErr
	}
	if sql != listPartitionsSQL {
		return nil, errors.New("unexpected query")
	}
	return &fakeRows{data: f.rows, err: f.rowsErr}, nil
}

func (f *fakeCatalog) QueryRow(context.Context, string, ...any) pgx.Row { return &fakeRows{} }

func (f *fakeCatalog) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	return 0, nil
}

func (f *fakeCatalog) SendBatch(context.Context, *pgx.Batch) pgx.BatchResults { return nil }

func (f *fakeCatalog) statements() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.execs...)
}

// 当前时间 2026-11-15：当前月 202611，预建到 202602。
var partmanNow = time.Date(2026, 11, 15, 8, 0, 0, 0, time.UTC)

func newTestPartman(t *testing.T, cat *fakeCatalog, specs ...PartitionSpec) (*Partman, *clock.Fake) {
	t.Helper()
	clk := clock.NewFake(partmanNow)
	pm, err := NewPartman(cat, specs, WithPartmanClock(clk))
	require.NoError(t, err)
	return pm, clk
}

func TestPartmanPremakeOnEmpty(t *testing.T) {
	t.Parallel()
	cat := &fakeCatalog{}
	pm, _ := newTestPartman(t, cat, PartitionSpec{Table: "audit_log"})
	reports, err := pm.Maintain(t.Context())
	require.NoError(t, err)
	require.Len(t, reports, 1)
	assert.Equal(t, []string{"audit_log_p202611", "audit_log_p202612", "audit_log_p202701", "audit_log_p202702"},
		reports[0].Created)
	assert.Equal(t, 3, reports[0].FuturePartitions)
	stmts := cat.statements()
	require.Len(t, stmts, 4)
	assert.Equal(t, "CREATE TABLE audit_log_p202612 PARTITION OF audit_log FOR VALUES FROM "+
		"('2026-12-01 00:00:00+00') TO ('2027-01-01 00:00:00+00');\n", stmts[1])
	assert.InDelta(t, 4, testutil.ToFloat64(pm.metrics.created.WithLabelValues("audit_log")), 0)
	assert.InDelta(t, 3, testutil.ToFloat64(pm.metrics.future.WithLabelValues("audit_log")), 0)
	assert.InDelta(t, 1, testutil.ToFloat64(pm.metrics.runs.WithLabelValues("audit_log", "ok")), 0)
}

func TestPartmanSkipsExistingAndAppliesRLS(t *testing.T) {
	t.Parallel()
	cat := &fakeCatalog{rows: [][]any{
		{"audit_log_p202611", true, false},
		{"audit_log_p202612", true, false},
		{"audit_log_p999999", true, false}, // 非法月份，不属于 partman 管理
	}}
	pm, _ := newTestPartman(t, cat, PartitionSpec{
		Table: "public.audit_log", PremakeMonths: 3, RLS: &RLSOptions{PlatformRole: "iam_platform"},
	})
	reports, err := pm.Maintain(t.Context())
	require.NoError(t, err)
	assert.Equal(t, []string{"audit_log_p202701", "audit_log_p202702"}, reports[0].Created)
	stmts := cat.statements()
	require.Len(t, stmts, 2)
	assert.True(t, strings.HasPrefix(stmts[0], "CREATE TABLE public.audit_log_p202701 PARTITION OF public.audit_log"))
	assert.Contains(t, stmts[0], "ALTER TABLE public.audit_log_p202701 FORCE ROW LEVEL SECURITY;")
	assert.Contains(t, stmts[0], "CREATE POLICY rls_audit_log_p202701_platform ON public.audit_log_p202701 TO iam_platform")
}

func TestPartmanGrants(t *testing.T) {
	t.Parallel()
	cat := &fakeCatalog{rows: [][]any{
		{"login_log_p202611", true, false}, {"login_log_p202612", true, false}, {"login_log_p202701", true, false},
	}}
	pm, _ := newTestPartman(t, cat, PartitionSpec{
		Table: "login_log",
		Grants: []PartitionGrant{
			{Revoke: true, Privileges: []string{"update", " DELETE", "truncate"}, Role: "iam_app"},
			{Privileges: []string{"SELECT"}, Role: "iam_readonly"},
		},
	})
	_, err := pm.Maintain(t.Context())
	require.NoError(t, err)
	stmts := cat.statements()
	require.Len(t, stmts, 1)
	assert.Contains(t, stmts[0], "REVOKE UPDATE, DELETE, TRUNCATE ON login_log_p202702 FROM iam_app;")
	assert.Contains(t, stmts[0], "GRANT SELECT ON login_log_p202702 TO iam_readonly;")
}

func TestPartmanRetention(t *testing.T) {
	t.Parallel()
	var dropped []string
	cat := &fakeCatalog{rows: [][]any{
		{"audit_log_p202604", false, false}, // 已分离未删除的残留
		{"audit_log_p202605", true, true},   // 上次 DETACH CONCURRENTLY 中断
		{"audit_log_p202606", true, false},  // 需要分离并删除
		{"audit_log_p202607", true, false},  // 上界 2026-08-01 晚于截止时间，保留
		{"audit_log_p202611", true, false},
		{"audit_log_p202612", true, false},
		{"audit_log_p202701", true, false},
		{"audit_log_p202702", true, false},
	}}
	pm, _ := newTestPartman(t, cat, PartitionSpec{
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
	}, cat.statements())
	assert.InDelta(t, 3, testutil.ToFloat64(pm.metrics.dropped.WithLabelValues("audit_log")), 0)
}

func TestPartmanErrors(t *testing.T) {
	t.Parallel()
	t.Run("list error", func(t *testing.T) {
		t.Parallel()
		pm, _ := newTestPartman(t, &fakeCatalog{queryErr: pgErr("42P01")}, PartitionSpec{Table: "audit_log"})
		_, err := pm.Maintain(t.Context())
		require.ErrorContains(t, err, "列出分区")
		assert.InDelta(t, 1, testutil.ToFloat64(pm.metrics.runs.WithLabelValues("audit_log", "error")), 0)
	})
	t.Run("rows error", func(t *testing.T) {
		t.Parallel()
		pm, _ := newTestPartman(t, &fakeCatalog{rowsErr: errors.New("broken")}, PartitionSpec{Table: "audit_log"})
		_, err := pm.Maintain(t.Context())
		require.ErrorContains(t, err, "broken")
	})
	t.Run("scan error", func(t *testing.T) {
		t.Parallel()
		cat := &fakeCatalog{rows: [][]any{{"audit_log_p202611", true}}}
		pm, _ := newTestPartman(t, cat, PartitionSpec{Table: "audit_log"})
		_, err := pm.Maintain(t.Context())
		require.ErrorContains(t, err, "读取分区")
	})
	t.Run("create race and failure", func(t *testing.T) {
		t.Parallel()
		cat := &fakeCatalog{execErr: func(sql string) error {
			switch {
			case strings.Contains(sql, "p202611"):
				return pgErr(SQLStateDuplicateTable) // 其他实例已创建
			case strings.Contains(sql, "p202612"):
				return pgErr(SQLStateInsufficientPriv)
			}
			return nil
		}}
		pm, _ := newTestPartman(t, cat, PartitionSpec{Table: "audit_log"}, PartitionSpec{Table: "login_log"})
		reports, err := pm.Maintain(t.Context())
		require.ErrorContains(t, err, "创建分区 audit_log_p202612")
		assert.Equal(t, []string{"audit_log_p202701", "audit_log_p202702"}, reports[0].Created)
		assert.Equal(t, 2, reports[0].FuturePartitions)
		assert.Len(t, reports[1].Created, 2, "单表失败不影响其他表（login 的 p202611/p202612 同样命中错误规则）")
	})
	t.Run("drop failures", func(t *testing.T) {
		t.Parallel()
		cat := &fakeCatalog{
			rows: [][]any{{"audit_log_p202601", true, false}, {"audit_log_p202602", false, false}},
			execErr: func(sql string) error {
				if strings.Contains(sql, "DETACH") {
					return pgErr(SQLStateLockNotAvailable)
				}
				return nil
			},
		}
		pm, _ := newTestPartman(t, cat, PartitionSpec{
			Table: "audit_log", Retention: 180 * 24 * time.Hour,
			BeforeDrop: func(context.Context, string) error { return errors.New("export failed") },
		})
		_, err := pm.Maintain(t.Context())
		require.ErrorContains(t, err, "分离分区 audit_log_p202601")
		require.ErrorContains(t, err, "export failed")
	})
	t.Run("drop exec failure", func(t *testing.T) {
		t.Parallel()
		cat := &fakeCatalog{
			rows: [][]any{{"audit_log_p202601", false, false}},
			execErr: func(sql string) error {
				if strings.HasPrefix(sql, "DROP") {
					return pgErr("XX000")
				}
				return nil
			},
		}
		pm, _ := newTestPartman(t, cat, PartitionSpec{Table: "audit_log", Retention: time.Hour})
		_, err := pm.Maintain(t.Context())
		require.ErrorContains(t, err, "删除分区 audit_log_p202601")
	})
	t.Run("bad rls options", func(t *testing.T) {
		t.Parallel()
		pm, _ := newTestPartman(t, &fakeCatalog{}, PartitionSpec{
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
			_, err := NewPartman(&fakeCatalog{}, tt.specs)
			require.ErrorContains(t, err, tt.want)
		})
	}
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
	pm, _ := newTestPartman(t, &fakeCatalog{}, PartitionSpec{Table: "audit_log"})
	reg := prometheus.NewRegistry()
	require.NoError(t, pm.Register(reg))
	require.ErrorContains(t, pm.Register(reg), "注册 partman 指标")

	// 中途失败时回滚已注册的部分：冲突解除后可重新注册。
	pm2, _ := newTestPartman(t, &fakeCatalog{}, PartitionSpec{Table: "audit_log"})
	reg2 := prometheus.NewRegistry()
	fr := &failingRegisterer{Registerer: reg2, failAt: 4, err: errors.New("boom")}
	require.ErrorContains(t, pm2.Register(fr), "注册 partman 指标")
	assert.Equal(t, 3, fr.unregistered)
	require.NoError(t, pm2.Register(reg2))
}

func TestMaintainer(t *testing.T) {
	t.Parallel()
	cat := &fakeCatalog{}
	pm, clk := newTestPartman(t, cat, PartitionSpec{Table: "audit_log"})
	var logs bytes.Buffer
	var mu sync.Mutex
	leader := false
	m, err := NewMaintainer(pm, time.Hour, slog.New(slog.NewJSONHandler(&lockedWriter{w: &logs, mu: &mu}, nil)),
		WithLeaderCheck(func(context.Context) bool {
			mu.Lock()
			defer mu.Unlock()
			return leader
		}))
	require.NoError(t, err)
	assert.Equal(t, "db-partman", m.Name())

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- m.Run(ctx) }()

	// 非 leader：启动时的那一轮被跳过。
	require.Eventually(t, func() bool { return clk.Waiters() > 0 }, 5*time.Second, time.Millisecond)
	cat.mu.Lock()
	assert.Equal(t, 0, cat.queries)
	cat.mu.Unlock()

	mu.Lock()
	leader = true
	mu.Unlock()
	clk.Advance(time.Hour)
	require.Eventually(t, func() bool {
		cat.mu.Lock()
		defer cat.mu.Unlock()
		return cat.queries == 1 && len(cat.execs) == 4
	}, 5*time.Second, time.Millisecond)

	cat.mu.Lock()
	cat.queryErr = errors.New("db down")
	cat.mu.Unlock()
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
	pm, _ := newTestPartman(t, &fakeCatalog{queryErr: context.Canceled}, PartitionSpec{Table: "audit_log"})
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
	pm, _ := newTestPartman(t, &fakeCatalog{}, PartitionSpec{Table: "audit_log"})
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
