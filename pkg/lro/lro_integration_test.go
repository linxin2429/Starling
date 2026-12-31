//go:build integration

package lro_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/pressly/goose/v3"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/lro"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

const table = "it_task"

var (
	pg       *testutil.Postgres
	tenantA  = uuid.MustParse("0190f3c2-0000-7000-8000-0000000000a1")
	tenantB  = uuid.MustParse("0190f3c2-0000-7000-8000-0000000000b2")
	svcSeq   atomic.Int64
	waitLong = 30 * time.Second
)

// TestMain 为整个包启动一次 PostgreSQL 容器，每个测试使用独立的 database 与账号（TEST-26）。
func TestMain(m *testing.M) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	var err error
	pg, err = testutil.StartPostgres(ctx)
	cancel()
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	code := m.Run()
	if err := pg.Terminate(); err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
	os.Exit(code)
}

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// itEnv 是一个独立的测试库（任务表、outbox、业务表）、NATS 连接、outbox relay 与 Store。
type itEnv struct {
	t        *testing.T
	svc      string
	d        *testutil.Database
	admin    *pgx.Conn
	app      *db.DB
	platform *db.DB
	conn     *mq.Conn
	reg      *prometheus.Registry
	store    *lro.Store
	tx       lro.Transactor

	// failTerminal 大于 0 时 OnTerminal 返回错误并减一（模拟钩子失败使事务回滚）。
	failTerminal atomic.Int32
	mu           sync.Mutex
	after        []afterCall
}

type afterCall struct {
	id    uuid.UUID
	state lro.State
}

// bizDDL 是测试用的业务表：每一步写一行 it_item；终态钩子写一行 it_terminal。
const bizDDL = `CREATE TABLE it_item (tenant_id uuid NOT NULL, task_id uuid NOT NULL, step bigint NOT NULL);
CREATE TABLE it_terminal (tenant_id uuid NOT NULL, task_id uuid NOT NULL, state text NOT NULL);`

func goMigration(version int64, up, down string) *goose.Migration {
	run := func(stmt string) *goose.GoFunc {
		return &goose.GoFunc{RunTx: func(ctx context.Context, tx *sql.Tx) error {
			_, err := tx.ExecContext(ctx, stmt)
			return err
		}}
	}
	return goose.NewGoMigration(version, run(up), run(down))
}

func migrator(t *testing.T, d *testutil.Database) *db.Migrator {
	t.Helper()
	task, err := lro.Migration(1, table, lro.Roles{Platform: d.PlatformRole()})
	require.NoError(t, err)
	cfg := db.DefaultMigrateConfig("lro-it")
	cfg.DSN, cfg.Password = d.MigratorDSN, d.Password
	m, err := db.OpenMigrator(cfg, fstest.MapFS{}, db.WithOutput(&bytes.Buffer{}), db.WithGoMigrations(task,
		goMigration(2, outbox.SchemaUp, outbox.SchemaDown),
		goMigration(3, bizDDL, "DROP TABLE it_item; DROP TABLE it_terminal;")))
	require.NoError(t, err)
	t.Cleanup(func() { _ = m.Close() })
	return m
}

func openPool(t *testing.T, dsn, password string, platform bool) *db.DB {
	t.Helper()
	cfg := db.DefaultConfig("lro-it")
	cfg.DSN, cfg.Password, cfg.MaxConns, cfg.AllowPlatform = dsn, password, 8, platform
	p, err := db.Open(t.Context(), cfg)
	require.NoError(t, err)
	t.Cleanup(p.Close)
	return p
}

func setup(t *testing.T, natsURL string, clk clock.Clock) *itEnv {
	t.Helper()
	d := pg.NewDatabase(t)
	require.NoError(t, migrator(t, d).Run(t.Context(), []string{"up"}))
	admin, err := pgx.Connect(t.Context(), pg.AdminDSNFor(t, d.Name))
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Close(context.Background()) })
	e := &itEnv{
		t: t, svc: fmt.Sprintf("it%d", svcSeq.Add(1)), d: d, admin: admin, reg: prometheus.NewRegistry(),
		app: openPool(t, d.AppDSN, d.Password, false), platform: openPool(t, d.PlatformDSN, d.Password, true),
	}
	cfg := mq.DefaultConfig()
	cfg.Servers = []string{natsURL}
	e.conn, err = mq.Connect(t.Context(), cfg, mq.WithLogger(quiet()), mq.WithRegisterer(e.reg))
	require.NoError(t, err)
	t.Cleanup(func() { _ = e.conn.Close(context.Background()) })
	require.NoError(t, mq.EnsureStreams(t.Context(), e.conn.JetStream(),
		mq.TasksStream(mq.StreamOptions{}), mq.DLQStream(mq.StreamOptions{})))

	e.tx = lro.NewTransactor(e.app)
	e.store, err = lro.NewStore(table, outbox.NewWriter(outbox.WriterOptions{Service: e.svc}), lro.StoreOptions{
		Service: e.svc, OnTerminal: e.onTerminal, AfterTerminal: e.afterTerminal, Clock: clk,
		Metrics: lro.NewMetrics(e.reg), Logger: quiet(),
	})
	require.NoError(t, err)
	e.startRelay()
	return e
}

// startRelay 运行服务的 outbox relay，把任务步骤消息发布到 TASKS。
func (e *itEnv) startRelay() {
	t := e.t
	el, err := leader.New(t.Context(), e.conn.JetStream(), leader.Config{Bucket: "lro_it", TTL: time.Second},
		"outbox."+e.svc, "relay-"+e.svc, leader.WithLogger(quiet()))
	require.NoError(t, err)
	r, err := outbox.NewRelay(e.app.Gorm(), mq.NewPublisher(e.conn, mq.PublisherOptions{Service: e.svc}), el, e.svc,
		outbox.RelayConfig{PollInterval: 10 * time.Millisecond, MaxIdleInterval: 50 * time.Millisecond},
		outbox.WithLogger(quiet()))
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = r.Run(ctx); close(done) }()
	t.Cleanup(func() { cancel(); <-done })
}

func (e *itEnv) onTerminal(ctx context.Context, tx *gorm.DB, t *lro.Task, to lro.State) error {
	if e.failTerminal.Load() > 0 {
		e.failTerminal.Add(-1)
		return errors.New("模拟终态钩子失败")
	}
	return tx.WithContext(ctx).Exec(`INSERT INTO it_terminal (tenant_id, task_id, state) VALUES (?, ?, ?)`,
		t.TenantID, t.ID, string(to)).Error
}

func (e *itEnv) afterTerminal(_ context.Context, t *lro.Task, to lro.State) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.after = append(e.after, afterCall{id: t.ID, state: to})
	return nil
}

// afterCalls 返回 AfterTerminal 对任务 id 的调用。
func (e *itEnv) afterCalls(id uuid.UUID) []lro.State {
	e.mu.Lock()
	defer e.mu.Unlock()
	var out []lro.State
	for _, c := range e.after {
		if c.id == id {
			out = append(out, c.state)
		}
	}
	return out
}

// terminalRows 返回 it_terminal 中任务 id 的记录（OnTerminal 与终态同事务写入）。
func (e *itEnv) terminalRows(id uuid.UUID) []string {
	rows, err := e.admin.Query(e.t.Context(), `SELECT state FROM it_terminal WHERE task_id = $1`, id)
	require.NoError(e.t, err)
	out, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(e.t, err)
	return out
}

// items 返回任务每一步写入的业务行数。
func (e *itEnv) items(id uuid.UUID) map[int64]int {
	rows, err := e.admin.Query(e.t.Context(), `SELECT step, count(*) FROM it_item WHERE task_id = $1 GROUP BY step`, id)
	require.NoError(e.t, err)
	defer rows.Close()
	out := map[int64]int{}
	for rows.Next() {
		var (
			step int64
			n    int
		)
		require.NoError(e.t, rows.Scan(&step, &n))
		out[step] = n
	}
	require.NoError(e.t, rows.Err())
	return out
}

// outboxRows 返回 outbox 中的记录数（每条是一步的消息）。
func (e *itEnv) outboxRows() int {
	var n int
	require.NoError(e.t, e.admin.QueryRow(e.t.Context(), `SELECT count(id) FROM mq_outbox`).Scan(&n))
	return n
}

func (e *itEnv) create(tenant uuid.UUID, kind string) *lro.Task {
	t := &lro.Task{TenantID: tenant, Kind: kind, CreatedBy: "user:u1", Params: json.RawMessage(`{"rows":10}`)}
	require.NoError(e.t, e.tx.InTx(e.t.Context(), tenant, func(ctx context.Context, tx *gorm.DB) error {
		return e.store.Create(ctx, tx, t)
	}))
	return t
}

func (e *itEnv) get(tenant, id uuid.UUID) *lro.Task {
	var t *lro.Task
	require.NoError(e.t, e.tx.InTx(e.t.Context(), tenant, func(ctx context.Context, tx *gorm.DB) error {
		var err error
		t, err = e.store.Get(ctx, tx, tenant, id)
		return err
	}))
	return t
}

// cancel 请求取消并在提交后调用 Committed。
func (e *itEnv) cancel(tenant, id uuid.UUID) (*lro.Task, bool) {
	t, changed, err := e.tryCancel(tenant, id)
	require.NoError(e.t, err)
	return t, changed
}

// tryCancel 以 user:u2 请求取消，返回 RequestCancel 的全部结果；成功时在提交后调用 Committed。
func (e *itEnv) tryCancel(tenant, id uuid.UUID) (*lro.Task, bool, error) {
	var (
		t       *lro.Task
		changed bool
		cerr    error
	)
	require.NoError(e.t, e.tx.InTx(e.t.Context(), tenant, func(ctx context.Context, tx *gorm.DB) error {
		t, changed, cerr = e.store.RequestCancel(ctx, tx, tenant, id, "user:u2")
		return nil
	}))
	if cerr == nil {
		e.store.Committed(e.t.Context(), t)
	}
	return t, changed, cerr
}

// updatedBy 返回任务行的 updated_by（以管理员连接读取）。
func (e *itEnv) updatedBy(id uuid.UUID) string {
	var by string
	require.NoError(e.t, e.admin.QueryRow(e.t.Context(), `SELECT updated_by FROM `+table+` WHERE id = $1`, id).Scan(&by))
	return by
}

func (e *itEnv) waitState(tenant, id uuid.UUID, want lro.State) *lro.Task {
	e.t.Helper()
	var got *lro.Task
	require.Eventually(e.t, func() bool {
		got = e.get(tenant, id)
		return got.State == want
	}, waitLong, 20*time.Millisecond, "任务未进入 %s", want)
	return got
}

// runnerSpec 是测试用的 durable 参数：AckWait 2s、HandlerTimeout 1s、MaxDeliver 3、重投退避 20～100ms。
func runnerSpec(maxDeliver int) mq.ConsumerSpec {
	return mq.ConsumerSpec{
		AckWait: 2 * time.Second, HandlerTimeout: time.Second, MaxDeliver: maxDeliver,
		Retry: mq.Backoff{Base: 20 * time.Millisecond, Max: 100 * time.Millisecond}, DisableAdvisory: true,
	}
}

// blockingSpec 用于步骤内由测试控制放行的用例：HandlerTimeout 足够长，等待期间不会超时。
func blockingSpec() mq.ConsumerSpec {
	spec := runnerSpec(3)
	spec.AckWait, spec.HandlerTimeout = 20*time.Second, 15*time.Second
	return spec
}

// startRunner 运行执行者，返回停止函数（等待在途消息处理完成，可重复调用）。
func (e *itEnv) startRunner(opts lro.RunnerOptions) (stop func()) {
	e.t.Helper()
	if opts.Kind == "" {
		opts.Kind = "import"
	}
	if opts.Consumer.MaxDeliver == 0 {
		opts.Consumer = runnerSpec(3)
	}
	r, err := lro.NewRunner(e.conn, e.store, e.tx, opts)
	require.NoError(e.t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	var once sync.Once
	stop = func() {
		once.Do(func() {
			cancel()
			require.NoError(e.t, <-done)
		})
	}
	e.t.Cleanup(stop)
	return stop
}

// startVictim 以独立的 NATS 连接运行执行者，返回该连接；测试直接关闭底层连接模拟进程崩溃（不 ack、不等在途消息）。
func (e *itEnv) startVictim(natsURL string, opts lro.RunnerOptions) *mq.Conn {
	e.t.Helper()
	cfg := mq.DefaultConfig()
	cfg.Servers = []string{natsURL}
	conn, err := mq.Connect(e.t.Context(), cfg, mq.WithLogger(quiet()), mq.WithRegisterer(prometheus.NewRegistry()))
	require.NoError(e.t, err)
	r, err := lro.NewRunner(conn, e.store, e.tx, opts)
	require.NoError(e.t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = r.Run(ctx); close(done) }() // 连接被强制关闭后 Run 的错误不重要
	e.t.Cleanup(func() { cancel(); <-done; conn.NATS().Close() })
	return conn
}

// stepsMetric 返回 iot_lro_steps_total{result} 的值。
func (e *itEnv) stepsMetric(result string) float64 {
	mfs, err := e.reg.Gather()
	require.NoError(e.t, err)
	for _, mf := range mfs {
		if mf.GetName() != "iot_lro_steps_total" {
			continue
		}
		for _, m := range mf.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "result" && l.GetValue() == result {
					return m.GetCounter().GetValue()
				}
			}
		}
	}
	return 0
}

// dlqCount 返回 durable 写入 DLQ 的消息数。
func (e *itEnv) dlqCount(durable string) uint64 {
	s, err := e.conn.JetStream().Stream(e.t.Context(), mq.StreamDLQ)
	require.NoError(e.t, err)
	subject := mq.DLQSubject(e.svc, durable)
	info, err := s.Info(e.t.Context(), jetstream.WithSubjectFilter(subject))
	require.NoError(e.t, err)
	return info.State.Subjects[subject]
}

// itemStep 每步写一行 it_item，第 last 步结束任务（end 为 nil 时 Succeed，否则 Finish(*end, endErr)）。
// 各钩子用于注入故障：prepare 在 Prepare 中、afterInsert 在写入业务行之后（使事务回滚）调用，inTx 在 afterInsert
// 之后以步骤事务执行语句。
type itemStep struct {
	last        int64
	end         *lro.State
	endErr      error
	prepare     func(ctx context.Context, t *lro.Task) error
	afterInsert func(ctx context.Context, t *lro.Task) error
	inTx        func(ctx context.Context, tx *gorm.DB, t *lro.Task) error
	mu          sync.Mutex
	applies     map[int64]int
}

func (s *itemStep) Prepare(ctx context.Context, t *lro.Task) (any, error) {
	if s.prepare != nil {
		if err := s.prepare(ctx, t); err != nil {
			return nil, err
		}
	}
	return t.Step, nil
}

func (s *itemStep) Apply(ctx context.Context, tx *gorm.DB, t *lro.Task, prepared any, sc lro.StepContext) error {
	s.mu.Lock()
	if s.applies == nil {
		s.applies = map[int64]int{}
	}
	s.applies[t.Step]++
	s.mu.Unlock()
	if prepared.(int64) != t.Step {
		return mq.Permanent(fmt.Errorf("Prepare 的结果 %v 与步骤 %d 不符", prepared, t.Step))
	}
	if err := tx.WithContext(ctx).Exec(`INSERT INTO it_item (tenant_id, task_id, step) VALUES (?, ?, ?)`,
		t.TenantID, t.ID, t.Step).Error; err != nil {
		return err
	}
	if s.afterInsert != nil {
		if err := s.afterInsert(ctx, t); err != nil {
			return err
		}
	}
	if s.inTx != nil {
		if err := s.inTx(ctx, tx, t); err != nil {
			return err
		}
	}
	result := json.RawMessage(fmt.Sprintf(`{"items":%d}`, t.Step+1))
	if t.Step < s.last {
		return sc.Advance(json.RawMessage(fmt.Sprintf(`{"next":%d}`, t.Step+1)), result, int((t.Step+1)*100/(s.last+1)))
	}
	if s.end != nil {
		return sc.Finish(*s.end, s.endErr)
	}
	return sc.Succeed(result)
}

func (s *itemStep) appliesOf(step int64) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.applies[step]
}

func steps(s lro.Step) func(*lro.Task) (lro.Step, error) {
	return func(*lro.Task) (lro.Step, error) { return s, nil }
}

// once 返回一个只在每个步骤第一次调用时返回 err 的注入函数（match 选择步骤）。
func once(match func(step int64) bool, err error) func(context.Context, *lro.Task) error {
	var (
		mu   sync.Mutex
		seen = map[int64]bool{}
	)
	return func(_ context.Context, t *lro.Task) error {
		mu.Lock()
		defer mu.Unlock()
		if !match(t.Step) || seen[t.Step] {
			return nil
		}
		seen[t.Step] = true
		return err
	}
}

// assertEachOnce 断言第 0～last 步的业务行恰好各一行（无重复、无遗漏）。
func assertEachOnce(t *testing.T, got map[int64]int, last int64) {
	t.Helper()
	want := map[int64]int{}
	for s := int64(0); s <= last; s++ {
		want[s] = 1
	}
	assert.Equal(t, want, got)
}

func TestIntegrationLRO(t *testing.T) {
	natsURL := mqtest.StartNATS(t)

	t.Run("迁移：RLS、平台账号只读、注释完整、可回滚重建", func(t *testing.T) {
		d := pg.NewDatabase(t)
		m := migrator(t, d)
		require.NoError(t, m.Run(t.Context(), []string{"up"}))
		require.NoError(t, m.Run(t.Context(), []string{"down-to", "0"}))
		require.NoError(t, m.Run(t.Context(), []string{"up"}))
		admin, err := pgx.Connect(t.Context(), pg.AdminDSNFor(t, d.Name))
		require.NoError(t, err)
		defer admin.Close(context.Background())
		var missing int
		require.NoError(t, admin.QueryRow(t.Context(), `SELECT count(*) FROM pg_class c
			JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
			WHERE c.relname = $1 AND (col_description(c.oid, a.attnum) IS NULL OR obj_description(c.oid, 'pg_class') IS NULL)`,
			table).Scan(&missing))
		assert.Zero(t, missing, "每列都有注释")
		var rls, force bool
		require.NoError(t, admin.QueryRow(t.Context(),
			`SELECT relrowsecurity, relforcerowsecurity FROM pg_class WHERE relname = $1`, table).Scan(&rls, &force))
		assert.True(t, rls)
		assert.True(t, force)
		var sel, ins, del, upd, trunc bool
		require.NoError(t, admin.QueryRow(t.Context(), `SELECT has_table_privilege($1, $2, 'SELECT'),
			has_table_privilege($1, $2, 'INSERT'), has_table_privilege($1, $2, 'DELETE'),
			has_table_privilege($1, $2, 'UPDATE'), has_table_privilege($1, $2, 'TRUNCATE')`,
			d.PlatformRole(), table).Scan(&sel, &ins, &del, &upd, &trunc))
		assert.True(t, sel)
		assert.False(t, ins, "平台账号只有 SELECT")
		assert.False(t, del)
		assert.False(t, upd)
		assert.False(t, trunc)
		var partial int
		require.NoError(t, admin.QueryRow(t.Context(), `SELECT count(*) FROM pg_indexes WHERE tablename = $1
			AND indexname IN ('idx_it_task_state_progress_time', 'idx_it_task_end_time') AND indexdef LIKE '%WHERE%'`,
			table).Scan(&partial))
		assert.Equal(t, 2, partial, "两个清理用的部分索引")
		_, err = admin.Exec(t.Context(), `INSERT INTO `+table+` (id, tenant_id, kind, state, progress_time, created_by,
			updated_by) VALUES ($1, $2, 'Bad-Kind', 'queued', now(), 'x', 'x')`, uuid.Must(uuid.NewV7()), tenantA)
		require.Error(t, err)
		assert.Equal(t, "23514", db.SQLState(err), "种类不合规时违反 CHECK")
	})

	t.Run("租户隔离：跨租户读写不到，未设置租户时报错（PG-29）", func(t *testing.T) {
		e := setup(t, natsURL, nil)
		a, b := e.create(tenantA, "import"), e.create(tenantB, "import")
		err := e.tx.InTx(t.Context(), tenantA, func(ctx context.Context, tx *gorm.DB) error {
			var n int64
			if err := tx.Raw(`SELECT count(id) FROM ` + table).Scan(&n).Error; err != nil {
				return err
			}
			assert.Equal(t, int64(1), n, "只看到本租户的任务")
			_, err := e.store.Get(ctx, tx, tenantB, b.ID)
			require.ErrorIs(t, err, lro.ErrNotFound)
			res := tx.Exec(`UPDATE `+table+` SET kind = 'export' WHERE id = ?`, b.ID)
			if res.Error != nil {
				return res.Error
			}
			assert.Zero(t, res.RowsAffected, "改写不到其他租户的任务")
			return nil
		})
		require.NoError(t, err)
		// 在租户 A 的事务中写入租户 B 的任务：违反策略的 WITH CHECK（42501）。
		err = e.tx.InTx(t.Context(), tenantA, func(_ context.Context, tx *gorm.DB) error {
			return tx.Exec(`INSERT INTO `+table+` (id, tenant_id, kind, state, progress_time, created_by, updated_by)
				VALUES (?, ?, 'import', 'queued', now(), 'x', 'x')`, uuid.Must(uuid.NewV7()), tenantB).Error
		})
		require.Error(t, err)
		assert.Equal(t, "42501", db.SQLState(err))
		err = e.tx.InTx(t.Context(), tenantA, func(_ context.Context, tx *gorm.DB) error {
			return tx.Exec(`UPDATE `+table+` SET tenant_id = ? WHERE id = ?`, tenantB, a.ID).Error
		})
		require.Error(t, err)
		assert.Equal(t, "42501", db.SQLState(err), "不能把本租户的任务改到其他租户")
		assert.Equal(t, lro.StateQueued, e.get(tenantB, b.ID).State)

		// 未设置租户（fail closed）：InTx 返回 ErrTenantRequired，连接池直连由 RLS 报错。
		err = e.app.InTx(t.Context(), func(context.Context) error { return nil })
		assert.True(t, db.IsTenantRequired(err), err)
		var n int64
		require.Error(t, e.app.Conn(t.Context()).Raw(`SELECT count(id) FROM `+table).Scan(&n).Error,
			"未设置租户时语句报错")
	})

	t.Run("步骤推进、步骤号去重与终态钩子（钩子失败时回滚）", func(t *testing.T) {
		e := setup(t, natsURL, nil)
		step := &itemStep{last: 4}
		e.failTerminal.Store(1) // 第一次进入终态时钩子失败：事务回滚，重投后成功
		e.startRunner(lro.RunnerOptions{Steps: steps(step)})
		task := e.create(tenantA, "import")
		got := e.waitState(tenantA, task.ID, lro.StateSucceeded)
		assert.Equal(t, 100, got.ProgressPercent)
		assert.JSONEq(t, `{"items":5}`, string(got.Result))
		assert.JSONEq(t, `{"next":4}`, string(got.Checkpoint))
		assert.NotNil(t, got.StartTime)
		assert.NotNil(t, got.EndTime)
		assertEachOnce(t, e.items(task.ID), 4)
		assert.Equal(t, 2, step.appliesOf(4), "终态钩子失败的那次 Apply 已回滚")
		assert.Equal(t, []string{"succeeded"}, e.terminalRows(task.ID), "OnTerminal 与终态同事务，回滚的那次不留记录")
		assert.Equal(t, []lro.State{lro.StateSucceeded}, e.afterCalls(task.ID), "AfterTerminal 只在提交后调用一次")
		assert.Equal(t, 5, e.outboxRows(), "每步一条消息")

		// 重复投递已执行过的步骤（等价于提交后、ack 前崩溃的重投）：步骤号不一致即跳过。
		skipped := e.stepsMetric("skipped")
		pub := mq.NewPublisher(e.conn, mq.PublisherOptions{Service: e.svc})
		for _, s := range []int64{0, 2, 4} {
			_, err := pub.Publish(t.Context(), mq.Event{
				Subject: mq.TaskSubject(e.svc, "import"), Type: lro.StepEventType(e.svc, "import"), Tenant: tenantA,
				Payload: &eventv1.TaskStep{TenantId: tenantA.String(), TaskId: task.ID.String(), Kind: "import", Step: s},
			})
			require.NoError(t, err)
		}
		require.Eventually(t, func() bool { return e.stepsMetric("skipped") >= skipped+3 }, waitLong, 20*time.Millisecond)
		assertEachOnce(t, e.items(task.ID), 4)
		assert.Len(t, e.afterCalls(task.ID), 1)
	})

	t.Run("检查点与下一步消息同事务（提交失败）", func(t *testing.T) {
		e := setup(t, natsURL, nil)
		// 延迟约束触发器在 COMMIT 时检查：把任务推进到第 2 步的事务提交失败。
		_, err := e.admin.Exec(t.Context(), `CREATE TABLE it_fail_commit (step bigint PRIMARY KEY);
			GRANT SELECT ON it_fail_commit TO `+e.d.AppRole()+`;
			INSERT INTO it_fail_commit VALUES (2);
			CREATE FUNCTION it_fail_commit_fn() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN
				IF EXISTS (SELECT 1 FROM it_fail_commit WHERE step = NEW.step) THEN
					RAISE EXCEPTION 'it: 模拟提交失败';
				END IF;
				RETURN NULL;
			END $$;
			CREATE CONSTRAINT TRIGGER it_fail_commit_tr AFTER UPDATE ON `+table+`
				DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION it_fail_commit_fn();`)
		require.NoError(t, err)
		step := &itemStep{last: 3}
		spec := runnerSpec(8)
		spec.Retry = mq.Backoff{Base: 200 * time.Millisecond, Max: time.Second}
		e.startRunner(lro.RunnerOptions{Steps: steps(step), Consumer: spec})
		task := e.create(tenantA, "import")
		require.Eventually(t, func() bool { return step.appliesOf(1) >= 2 }, waitLong, 10*time.Millisecond,
			"第 1 步提交失败后重投")
		got := e.get(tenantA, task.ID)
		assert.Equal(t, int64(1), got.Step, "检查点未推进")
		assert.JSONEq(t, `{"next":1}`, string(got.Checkpoint))
		assert.Equal(t, 2, e.outboxRows(), "下一步的消息随事务回滚")
		assert.Equal(t, map[int64]int{0: 1}, e.items(task.ID), "业务写入随事务回滚")

		_, err = e.admin.Exec(t.Context(), `DELETE FROM it_fail_commit`)
		require.NoError(t, err)
		e.waitState(tenantA, task.ID, lro.StateSucceeded)
		assertEachOnce(t, e.items(task.ID), 3)
		assert.Equal(t, 4, e.outboxRows())
	})

	t.Run("在任意步骤之间停掉执行者（优雅停止与注入错误）后结果不变", func(t *testing.T) {
		e := setup(t, natsURL, nil)
		const last = 9
		errCrash := errors.New("模拟崩溃")
		crashBeforeTx := once(func(s int64) bool { return s%3 == 0 }, errCrash) // Prepare 之后、事务之前崩溃
		// allowed 是测试放行到的步骤：之后的步骤暂不执行（暂时性错误，按退避重投），使停掉执行者的时刻落在两步之间。
		var allowed atomic.Int64
		step := &itemStep{
			last: last,
			prepare: func(ctx context.Context, t *lro.Task) error {
				if t.Step > allowed.Load() {
					return errors.New("尚未放行")
				}
				return crashBeforeTx(ctx, t)
			},
			afterInsert: once(func(s int64) bool { return s%3 == 1 }, errCrash), // 业务写入之后、提交之前崩溃
		}
		spec := runnerSpec(1000)
		task := e.create(tenantA, "import")
		for k := int64(0); k <= last; k++ {
			// 每一步换一个新的执行者：上一个执行者在第 k-1 步提交之后、第 k 步开始之前被停掉。
			stop := e.startRunner(lro.RunnerOptions{Steps: steps(step), Consumer: spec})
			allowed.Store(k)
			require.Eventually(t, func() bool {
				got := e.get(tenantA, task.ID)
				return got.Step > k || got.State.Terminal()
			}, waitLong, 10*time.Millisecond)
			stop()
		}
		e.startRunner(lro.RunnerOptions{Steps: steps(step), Consumer: spec})
		e.waitState(tenantA, task.ID, lro.StateSucceeded)
		assertEachOnce(t, e.items(task.ID), last)
		assert.Equal(t, []string{"succeeded"}, e.terminalRows(task.ID))
		assert.Len(t, e.afterCalls(task.ID), 1)
	})

	t.Run("执行者崩溃（断开连接、不 ack）后由新执行者在 AckWait 到期后接手，结果不变", func(t *testing.T) {
		e := setup(t, natsURL, nil)
		const last = 5
		// 第 1 步：Prepare 中崩溃（事务未开始）；第 3 步：业务写入后、提交前断开连接，随后提交成功但 ack 丢失。
		prep1, rel1 := make(chan struct{}), make(chan struct{})
		tx3, rel3 := make(chan struct{}), make(chan struct{})
		var crashed1, crashed3 atomic.Bool
		step := &itemStep{
			last: last,
			prepare: func(_ context.Context, t *lro.Task) error {
				if t.Step == 1 && !crashed1.Swap(true) {
					close(prep1)
					<-rel1
					return errors.New("执行者已崩溃")
				}
				return nil
			},
			afterInsert: func(_ context.Context, t *lro.Task) error {
				if t.Step == 3 && !crashed3.Swap(true) {
					close(tx3)
					<-rel3
				}
				return nil
			},
		}
		opts := lro.RunnerOptions{Kind: "import", Steps: steps(step), Consumer: runnerSpec(5)}
		task := e.create(tenantA, "import")

		victim1 := e.startVictim(natsURL, opts)
		<-prep1
		victim1.NATS().Close() // 进程崩溃：不 ack、不 nak，在途消息只能等 AckWait 到期后重投
		close(rel1)
		victim2 := e.startVictim(natsURL, opts) // 新执行者在 AckWait 到期后收到第 1 步的重投
		<-tx3
		victim2.NATS().Close()
		close(rel3) // 第 3 步的事务照常提交（业务行、检查点与第 4 步消息），ack 已无法送达
		require.Eventually(t, func() bool { return e.get(tenantA, task.ID).Step == 4 }, waitLong, 10*time.Millisecond)

		skipped := e.stepsMetric("skipped")
		e.startRunner(opts) // 第三个执行者：收到第 4 步消息与第 3 步的重投（步骤号已前进，跳过）
		e.waitState(tenantA, task.ID, lro.StateSucceeded)
		require.Eventually(t, func() bool { return e.stepsMetric("skipped") > skipped }, waitLong, 20*time.Millisecond,
			"第 3 步在 AckWait 到期后重投并被跳过")
		assertEachOnce(t, e.items(task.ID), last)
		assert.Equal(t, 1, step.appliesOf(3), "第 3 步只执行了一次 Apply")
		assert.Equal(t, []string{"succeeded"}, e.terminalRows(task.ID))
		assert.Len(t, e.afterCalls(task.ID), 1)
	})

	t.Run("取消在步骤事务内生效：由取消触发的收尾恰好执行一次后到达 CANCELED", func(t *testing.T) {
		e := setup(t, natsURL, nil)
		reached, release := make(chan struct{}), make(chan struct{})
		step := &itemStep{last: 9, prepare: func(_ context.Context, t *lro.Task) error {
			if t.Step == 2 {
				close(reached)
				<-release
			}
			return nil
		}}
		var (
			seen struct {
				sync.Mutex
				state, pending lro.State
				cancel         bool
			}
			finApplies             atomic.Int32
			finReached, finRelease = make(chan struct{}), make(chan struct{})
			finReachedOnce         sync.Once
		)
		fin := &funcStep{
			prepare: func(_ context.Context, t *lro.Task) (any, error) {
				seen.Lock()
				seen.state, seen.pending, seen.cancel = t.State, t.PendingState, t.CancelRequested
				seen.Unlock()
				finReachedOnce.Do(func() { close(finReached) })
				<-finRelease
				return nil, nil
			},
			apply: func(_ context.Context, _ *gorm.DB, _ *lro.Task, _ any, sc lro.StepContext) error {
				finApplies.Add(1)
				return sc.Succeed(json.RawMessage(`{"items":2,"files":2}`))
			},
		}
		e.startRunner(lro.RunnerOptions{Steps: steps(step), Finalizer: fin, Consumer: blockingSpec()})
		task := e.create(tenantA, "import")
		<-reached // 第 2 步的 Prepare 已开始（快照中尚未请求取消）
		_, changed := e.cancel(tenantA, task.ID)
		assert.True(t, changed)
		_, changed = e.cancel(tenantA, task.ID)
		assert.False(t, changed, "已请求取消时不再变化")
		close(release)
		<-finReached // 第 2 步看到取消标记，没有调用 Apply，已排入收尾
		inFinal, changed, err := e.tryCancel(tenantA, task.ID)
		require.NoError(t, err, "收尾目标为取消时返回当前任务")
		assert.False(t, changed)
		assert.Equal(t, lro.StateCanceled, inFinal.PendingState)
		close(finRelease)
		got := e.waitState(tenantA, task.ID, lro.StateCanceled)
		assert.Equal(t, int32(1), finApplies.Load(), "收尾恰好执行一次，不因取消标记反复排入")
		assert.Empty(t, got.PendingState)
		assert.JSONEq(t, `{"items":2,"files":2}`, string(got.Result))
		assert.Equal(t, map[int64]int{0: 1, 1: 1}, e.items(task.ID), "取消提交后不再执行 Apply 的业务写入")
		assert.Zero(t, step.appliesOf(2))
		seen.Lock()
		assert.Equal(t, lro.StateRunning, seen.state, "收尾期间仍为运行中")
		assert.Equal(t, lro.StateCanceled, seen.pending)
		assert.True(t, seen.cancel)
		seen.Unlock()
		assert.Equal(t, []string{"canceled"}, e.terminalRows(task.ID))
		assert.Equal(t, []lro.State{lro.StateCanceled}, e.afterCalls(task.ID))
		_, changed = e.cancel(tenantA, task.ID)
		assert.False(t, changed, "已取消时返回当前任务")
	})

	t.Run("取消与步骤事务争用任务行：取消提交后没有新的业务写入", func(t *testing.T) {
		e := setup(t, natsURL, nil)
		inTx, release := make(chan struct{}), make(chan struct{})
		step := &itemStep{last: 9, afterInsert: func(_ context.Context, t *lro.Task) error {
			if t.Step == 3 {
				close(inTx)
				<-release // 持有任务行的锁
			}
			return nil
		}}
		e.startRunner(lro.RunnerOptions{Steps: steps(step), Consumer: blockingSpec()})
		task := e.create(tenantA, "import")
		<-inTx
		cancelResult := make(chan bool, 1)
		go func() {
			var changed bool
			err := e.tx.InTx(context.Background(), tenantA, func(ctx context.Context, tx *gorm.DB) error {
				var err error
				_, changed, err = e.store.RequestCancel(ctx, tx, tenantA, task.ID, "user:u1")
				return err
			})
			if err != nil {
				changed = false
			}
			cancelResult <- changed
		}()
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			var waiting int
			require.NoError(c, e.admin.QueryRow(t.Context(), `SELECT count(*) FROM pg_stat_activity
				WHERE datname = $1 AND wait_event_type = 'Lock'`, e.d.Name).Scan(&waiting))
			assert.Positive(c, waiting)
		}, waitLong, 10*time.Millisecond, "取消请求等待步骤事务释放任务行")
		close(release)
		assert.True(t, <-cancelResult)
		e.waitState(tenantA, task.ID, lro.StateCanceled)
		assertEachOnce(t, e.items(task.ID), 3)
		assert.Zero(t, step.appliesOf(4), "取消之后的步骤不执行 Apply")
		assert.Equal(t, []string{"canceled"}, e.terminalRows(task.ID))
	})

	t.Run("排队中取消直接进入终态", func(t *testing.T) {
		e := setup(t, natsURL, nil)
		task := e.create(tenantA, "import") // 没有执行者
		got, changed := e.cancel(tenantA, task.ID)
		assert.True(t, changed)
		assert.Equal(t, lro.StateCanceled, got.State)
		assert.Equal(t, []string{"canceled"}, e.terminalRows(task.ID))
		assert.Equal(t, []lro.State{lro.StateCanceled}, e.afterCalls(task.ID))
		// 之后到达的 step 0 消息被跳过。
		step := &itemStep{last: 1}
		e.startRunner(lro.RunnerOptions{Steps: steps(step)})
		require.Eventually(t, func() bool { return e.stepsMetric("skipped") >= 1 }, waitLong, 20*time.Millisecond)
		assert.Empty(t, e.items(task.ID))
	})

	t.Run("Finish 经收尾进入 pending_state：配额失败收尾期间再次取消，终态仍为 FAILED", func(t *testing.T) {
		e := setup(t, natsURL, nil)
		failed := lro.StateFailed
		quota := errorx.ResourceExhausted(errorx.ReasonQuotaExceeded, "配额不足")
		step := &itemStep{last: 1, end: &failed, endErr: quota}
		var (
			finPending atomic.Value
			finApplies atomic.Int32
		)
		reached, release := make(chan struct{}), make(chan struct{})
		fin := &funcStep{
			prepare: func(_ context.Context, t *lro.Task) (any, error) {
				finPending.Store(t.PendingState)
				close(reached)
				<-release
				return nil, nil
			},
			apply: func(context.Context, *gorm.DB, *lro.Task, any, lro.StepContext) error {
				finApplies.Add(1)
				return nil // 收尾步骤不给出结果时同样进入 pending_state
			},
		}
		e.startRunner(lro.RunnerOptions{Steps: steps(step), Finalizer: fin, Consumer: blockingSpec()})
		task := e.create(tenantA, "import")
		<-reached // 已因 Finish(failed) 进入收尾
		byBefore := e.updatedBy(task.ID)
		inFinal, changed, err := e.tryCancel(tenantA, task.ID)
		require.ErrorIs(t, err, lro.ErrFinished, "收尾目标为失败时任务已结束")
		assert.False(t, changed, "changed=false，服务不写第二条审计")
		require.NotNil(t, inFinal)
		assert.False(t, inFinal.CancelRequested)
		assert.Equal(t, lro.StateFailed, inFinal.PendingState, "服务据此给出 metadata state")
		assert.Equal(t, byBefore, e.updatedBy(task.ID), "没有修改任务行")
		close(release)
		got := e.waitState(tenantA, task.ID, lro.StateFailed)
		assert.False(t, got.CancelRequested, "取消标记未被设置")
		assert.Equal(t, lro.StateFailed, finPending.Load())
		assert.Equal(t, int32(1), finApplies.Load())
		assert.Equal(t, int32(errorx.CodeResourceExhausted), got.Error.GetCode(), "收尾保留 Finish 的原因")
		assertEachOnce(t, e.items(task.ID), 1)
		assert.Equal(t, []string{"failed"}, e.terminalRows(task.ID))
		assert.Len(t, e.afterCalls(task.ID), 1)
	})

	t.Run("收尾步骤最后一次投递仍失败时直接 FAILED", func(t *testing.T) {
		e := setup(t, natsURL, nil)
		canceled := lro.StateCanceled
		step := &itemStep{last: 0, end: &canceled}
		fin := &funcStep{
			prepare: func(context.Context, *lro.Task) (any, error) {
				return nil, errorx.Unavailable(errorx.ReasonUnavailable, "S3 不可用")
			},
			apply: func(context.Context, *gorm.DB, *lro.Task, any, lro.StepContext) error { return nil },
		}
		e.startRunner(lro.RunnerOptions{Steps: steps(step), Finalizer: fin})
		task := e.create(tenantA, "import")
		got := e.waitState(tenantA, task.ID, lro.StateFailed)
		assert.Empty(t, got.PendingState)
		assert.Equal(t, int32(errorx.CodeUnavailable), got.Error.GetCode())
		assert.Equal(t, 3, got.Attempt)
		assert.Equal(t, []string{"failed"}, e.terminalRows(task.ID))
		assert.Len(t, e.afterCalls(task.ID), 1)
		require.Eventually(t, func() bool { return e.dlqCount(e.svc+"-task-import") == 1 }, waitLong, 20*time.Millisecond)
	})

	t.Run("永久错误与最后一次投递置 FAILED 并进入 DLQ", func(t *testing.T) {
		e := setup(t, natsURL, nil)
		perm := &itemStep{last: 3, afterInsert: func(_ context.Context, t *lro.Task) error {
			if t.Step == 1 {
				return mq.Permanent(errorx.InvalidArgument(errorx.ReasonInvalidArgument, "文件不合法"))
			}
			return nil
		}}
		flaky := &itemStep{last: 3, prepare: func(_ context.Context, t *lro.Task) error {
			if t.Step == 2 {
				return errorx.Unavailable(errorx.ReasonUnavailable, "PG 主库切换中")
			}
			return nil
		}}
		e.startRunner(lro.RunnerOptions{Kind: "import", Steps: steps(perm)})
		e.startRunner(lro.RunnerOptions{Kind: "export", Steps: steps(flaky)})
		a := e.create(tenantA, "import")
		b := e.create(tenantB, "export")
		gotA := e.waitState(tenantA, a.ID, lro.StateFailed)
		assert.Equal(t, int32(errorx.CodeInvalidArgument), gotA.Error.GetCode())
		assert.Equal(t, map[int64]int{0: 1}, e.items(a.ID), "永久错误的步骤已回滚")
		gotB := e.waitState(tenantB, b.ID, lro.StateFailed)
		assert.Equal(t, int32(errorx.CodeUnavailable), gotB.Error.GetCode())
		assert.Equal(t, 3, gotB.Attempt, "最后一次投递（MaxDeliver=3）时置失败")
		assertEachOnce(t, e.items(b.ID), 1)
		for _, id := range []uuid.UUID{a.ID, b.ID} {
			assert.Equal(t, []string{"failed"}, e.terminalRows(id))
			assert.Len(t, e.afterCalls(id), 1)
		}
		require.Eventually(t, func() bool {
			return e.dlqCount(e.svc+"-task-import") == 1 && e.dlqCount(e.svc+"-task-export") == 1
		}, waitLong, 20*time.Millisecond)
	})

	t.Run("步骤超过 HandlerTimeout 时按重投处理，最后一次置 FAILED", func(t *testing.T) {
		e := setup(t, natsURL, nil)
		// 第 1 步第一次投递超时、之后正常：任务照常完成。
		slowOnce := &itemStep{last: 2, prepare: func() func(context.Context, *lro.Task) error {
			var tripped atomic.Bool
			return func(ctx context.Context, t *lro.Task) error {
				if t.Step == 1 && !tripped.Swap(true) {
					<-ctx.Done()
					return ctx.Err()
				}
				return nil
			}
		}()}
		// 第 1 步每次都超时（忽略 ctx 后返回成功也不会进入事务）。
		slowAlways := &itemStep{last: 2, prepare: func(ctx context.Context, t *lro.Task) error {
			if t.Step == 1 {
				<-ctx.Done()
			}
			return nil
		}}
		e.startRunner(lro.RunnerOptions{Kind: "import", Steps: steps(slowOnce)})
		e.startRunner(lro.RunnerOptions{Kind: "export", Steps: steps(slowAlways)})
		a := e.create(tenantA, "import")
		b := e.create(tenantA, "export")
		gotA := e.waitState(tenantA, a.ID, lro.StateSucceeded)
		assertEachOnce(t, e.items(a.ID), 2)
		assert.Equal(t, 1, gotA.Attempt)
		gotB := e.waitState(tenantA, b.ID, lro.StateFailed)
		assert.Equal(t, int32(errorx.CodeDeadlineExceeded), gotB.Error.GetCode())
		assert.Equal(t, 3, gotB.Attempt)
		assert.Equal(t, map[int64]int{0: 1}, e.items(b.ID))
		assert.Zero(t, slowAlways.appliesOf(1), "超时的步骤不进入事务")
	})

	t.Run("Apply 在事务内超过 HandlerTimeout 时回滚并重投，最后一次置 FAILED", func(t *testing.T) {
		e := setup(t, natsURL, nil)
		// 业务行写入后执行长语句：持有任务行锁时 ctx 到期，pgx 取消语句、事务回滚，置失败的事务重新锁同一行。
		sleep := func(ctx context.Context, tx *gorm.DB, _ *lro.Task) error {
			return tx.WithContext(ctx).Exec(`SELECT pg_sleep(30)`).Error
		}
		var tripped atomic.Bool
		slowOnce := &itemStep{last: 2, inTx: func(ctx context.Context, tx *gorm.DB, t *lro.Task) error {
			if t.Step == 1 && !tripped.Swap(true) {
				return sleep(ctx, tx, t)
			}
			return nil
		}}
		slowAlways := &itemStep{last: 2, inTx: func(ctx context.Context, tx *gorm.DB, t *lro.Task) error {
			if t.Step == 1 {
				return sleep(ctx, tx, t)
			}
			return nil
		}}
		e.startRunner(lro.RunnerOptions{Kind: "import", Steps: steps(slowOnce)})
		e.startRunner(lro.RunnerOptions{Kind: "export", Steps: steps(slowAlways)})
		a := e.create(tenantA, "import")
		b := e.create(tenantA, "export")
		e.waitState(tenantA, a.ID, lro.StateSucceeded)
		assertEachOnce(t, e.items(a.ID), 2)
		assert.Equal(t, 2, slowOnce.appliesOf(1), "第一次超时回滚，重投后成功")
		gotB := e.waitState(tenantA, b.ID, lro.StateFailed)
		assert.Equal(t, int32(errorx.CodeDeadlineExceeded), gotB.Error.GetCode())
		assert.Equal(t, 3, gotB.Attempt)
		assert.Equal(t, 3, slowAlways.appliesOf(1))
		assert.Equal(t, map[int64]int{0: 1}, e.items(b.ID), "超时步骤的业务行没有残留")
		assert.Equal(t, []string{"failed"}, e.terminalRows(b.ID))
		assert.Equal(t, []lro.State{lro.StateFailed}, e.afterCalls(b.ID))
	})

	t.Run("Cleaner 只以平台账号读取并按租户写入", func(t *testing.T) {
		t0 := time.Date(2026, 12, 12, 8, 0, 0, 0, time.UTC)
		clk := clock.NewFake(t0.Add(-40 * 24 * time.Hour))
		e := setup(t, natsURL, clk)
		create := func(tenant uuid.UUID) *lro.Task { return e.create(tenant, "import") }
		expiredA, expiredB, keptEnded := create(tenantA), create(tenantB), create(tenantA)
		stuckQueued, stuckRunning, active := create(tenantA), create(tenantB), create(tenantA)
		setRow := func(id uuid.UUID, state string, progress time.Time, end *time.Time) {
			_, err := e.admin.Exec(t.Context(), `UPDATE `+table+` SET state = $2, progress_time = $3, end_time = $4
				WHERE id = $1`, id, state, progress, end)
			require.NoError(t, err)
		}
		old, recent := t0.Add(-31*24*time.Hour), t0.Add(-24*time.Hour)
		setRow(expiredA.ID, "succeeded", old, &old)
		setRow(expiredB.ID, "canceled", old, &old)
		setRow(keptEnded.ID, "failed", recent, &recent)
		setRow(stuckQueued.ID, "queued", t0.Add(-2*time.Hour), nil)
		setRow(stuckRunning.ID, "running", t0.Add(-90*time.Minute), nil)
		setRow(active.ID, "running", t0.Add(-10*time.Minute), nil)
		clk.Set(t0)

		// 平台账号可以跨租户读取，但不能改写任务表；应用账号只看到本租户。
		var all int
		require.NoError(t, e.platform.InTx(db.AsPlatform(t.Context()), func(ctx context.Context) error {
			return e.platform.Conn(ctx).Raw(`SELECT count(*) FROM ` + table).Scan(&all).Error
		}, db.ReadOnly()))
		assert.Equal(t, 6, all)
		err := e.platform.InTx(db.AsPlatform(t.Context()), func(ctx context.Context) error {
			return e.platform.Conn(ctx).Exec(`DELETE FROM ` + table).Error
		})
		require.Error(t, err)
		assert.Equal(t, "42501", db.SQLState(err), "平台账号没有 DELETE 权限")
		var own int
		require.NoError(t, e.tx.InTx(t.Context(), tenantB, func(_ context.Context, tx *gorm.DB) error {
			return tx.Raw(`SELECT count(*) FROM ` + table).Scan(&own).Error
		}))
		assert.Equal(t, 2, own, "应用账号只能看到本租户")

		lister := &countingLister{inner: lro.NewPlatformLister(e.platform)}
		var audits [][2]int
		var removed []uuid.UUID
		c, err := lro.NewCleaner(e.store, lister, e.tx, lro.CleanerOptions{
			StuckAfter: time.Hour, BatchSize: 1, Elector: elector{}, Logger: quiet(),
			OnDeleteExpired: func(ctx context.Context, tx *gorm.DB, tenant uuid.UUID, tasks []lro.ExpiredTask) error {
				require.Len(t, tasks, 1)
				assert.Equal(t, "import", tasks[0].Kind)
				var count int
				require.NoError(t, tx.WithContext(ctx).Raw(`SELECT count(*) FROM `+table+` WHERE tenant_id=? AND id=?`, tenant, tasks[0].ID).Scan(&count).Error)
				assert.Zero(t, count)
				removed = append(removed, tasks[0].ID)
				return nil
			},
			Audit: func(_ context.Context, deleted, failed int) error {
				audits = append(audits, [2]int{deleted, failed})
				return nil
			},
		})
		require.NoError(t, err)
		st, err := c.RunOnce(t.Context())
		require.NoError(t, err)
		assert.Equal(t, lro.CleanupStats{Deleted: 2, Failed: 2}, st)
		assert.ElementsMatch(t, []uuid.UUID{expiredA.ID, expiredB.ID}, removed)
		assert.Equal(t, [][2]int{{2, 2}}, audits)
		assert.Positive(t, lister.calls.Load(), "跨租户读取只经平台账号")

		var left []uuid.UUID
		rows, err := e.admin.Query(t.Context(), `SELECT id FROM `+table+` ORDER BY id`)
		require.NoError(t, err)
		left, err = pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
		require.NoError(t, err)
		assert.ElementsMatch(t, []uuid.UUID{keptEnded.ID, stuckQueued.ID, stuckRunning.ID, active.ID}, left)
		for _, id := range []uuid.UUID{stuckQueued.ID, stuckRunning.ID} {
			tenant := tenantA
			if id == stuckRunning.ID {
				tenant = tenantB
			}
			got := e.get(tenant, id)
			assert.Equal(t, lro.StateFailed, got.State, "排队中与运行中的卡住任务都被清理")
			assert.Equal(t, int32(errorx.CodeDeadlineExceeded), got.Error.GetCode())
			assert.Equal(t, []string{"failed"}, e.terminalRows(id))
			assert.Equal(t, []lro.State{lro.StateFailed}, e.afterCalls(id))
		}
		assert.Equal(t, lro.StateRunning, e.get(tenantA, active.ID).State)
		assert.Equal(t, "system:"+e.svc, e.updatedBy(stuckRunning.ID))
	})
}

// countingLister 记录平台只读事务的次数。
type countingLister struct {
	inner lro.PlatformLister
	calls atomic.Int32
}

func (l *countingLister) InReadOnly(ctx context.Context, fn func(context.Context, *gorm.DB) error) error {
	l.calls.Add(1)
	return l.inner.InReadOnly(ctx, fn)
}

// elector 总是当选。
type elector struct{}

func (elector) Run(ctx context.Context, fn func(context.Context) error) error { return fn(ctx) }
func (elector) FencingToken(context.Context) (uint64, error)                  { return 1, nil }

// funcStep 是由函数实现的步骤。
type funcStep struct {
	prepare func(ctx context.Context, t *lro.Task) (any, error)
	apply   func(ctx context.Context, tx *gorm.DB, t *lro.Task, prepared any, sc lro.StepContext) error
}

func (s *funcStep) Prepare(ctx context.Context, t *lro.Task) (any, error) { return s.prepare(ctx, t) }

func (s *funcStep) Apply(ctx context.Context, tx *gorm.DB, t *lro.Task, prepared any, sc lro.StepContext) error {
	return s.apply(ctx, tx, t, prepared, sc)
}

// TestProgressAfterCommit 用真实的 outbox、步骤执行者和订阅者核对推送与已提交的任务行。
func TestProgressAfterCommit(t *testing.T) {
	e := setup(t, mqtest.StartNATS(t), nil)
	var err error
	e.store, err = lro.NewStore(table, outbox.NewWriter(outbox.WriterOptions{Service: e.svc}), lro.StoreOptions{
		Service: e.svc, OnTerminal: e.onTerminal, AfterTerminal: e.afterTerminal,
		Publisher:   mq.NewPublisher(e.conn, mq.PublisherOptions{Service: e.svc}),
		Collections: map[string]string{"import": "deviceImportTasks"},
	})
	require.NoError(t, err)
	ch := make(chan *mq.Message, 8)
	sub, err := e.conn.Subscribe(t.Context(), mq.RealtimeSubject(tenantA, "task"), mq.SubscribeOptions{},
		func(_ context.Context, m *mq.Message) { ch <- m })
	require.NoError(t, err)
	require.NoError(t, e.conn.Flush(t.Context()))
	step := &itemStep{last: 2}
	e.failTerminal.Store(1)
	stop := e.startRunner(lro.RunnerOptions{Steps: steps(step)})
	task := &lro.Task{TenantID: tenantA, Kind: "import", CreatedBy: "user:" + tenantB.String()}
	require.NoError(t, e.tx.InTx(t.Context(), tenantA, func(ctx context.Context, tx *gorm.DB) error {
		return e.store.Create(ctx, tx, task)
	}))
	for _, percent := range []int32{33, 66, 100} {
		select {
		case m := <-ch:
			var u eventv1.TaskUpdate
			require.NoError(t, m.Unmarshal(&u))
			assert.Equal(t, percent, u.GetProgressPercent())
			assert.Equal(t, "deviceImportTasks/"+task.ID.String(), u.GetName())
			assert.Equal(t, task.CreatedBy, u.GetCreatedBy())
			row := e.get(tenantA, task.ID)
			assert.GreaterOrEqual(t, row.ProgressPercent, int(percent))
			if percent == 100 {
				assert.Equal(t, lro.StateSucceeded, row.State)
				assert.True(t, row.ProgressTime.Equal(u.GetUpdateTime().AsTime()))
				assert.True(t, row.ProgressTime.Truncate(time.Millisecond).Equal(m.Time()))
			}
		case <-time.After(waitLong):
			t.Fatalf("未收到 %d%% 的任务推送", percent)
		}
	}
	stop()
	require.NoError(t, sub.Drain())
	select {
	case <-sub.Closed():
	case <-time.After(waitLong):
		t.Fatal("排空订阅超时")
	}
	assert.Empty(t, ch, "终态事务回滚时不应推送")
	assert.Equal(t, 2, step.appliesOf(2))
}
