//go:build integration

package data

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/scheduler/internal/biz"
	"github.com/linxin2429/Starling/services/scheduler/internal/data/migrations"
	containers "github.com/linxin2429/Starling/services/scheduler/testutil"
)

var deps containers.Environment

func TestMain(m *testing.M) { os.Exit(deps.Run(m)) }

type pgFixture struct {
	app, platform *db.DB
	admin         *pgx.Conn
	store         *Store
	due           *DueStore
	clk           *clock.Fake
	partman       func() *db.Partman
}

func openDatabase(t *testing.T, pg *testutil.Postgres) *pgFixture {
	t.Helper()
	d := pg.NewDatabase(t)
	admin, err := pgx.Connect(t.Context(), pg.AdminDSNFor(t, d.Name))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, admin.Close(context.Background())) })
	_, err = admin.Exec(t.Context(), "ALTER ROLE "+d.PlatformRole()+" BYPASSRLS")
	require.NoError(t, err)
	gm, err := migrations.GoMigrations(migrations.Roles{App: d.AppRole(), Platform: d.PlatformRole()})
	require.NoError(t, err)
	cfg := db.DefaultMigrateConfig("scheduler")
	cfg.DSN, cfg.Password = d.MigratorDSN, d.Password
	m, err := db.OpenMigrator(cfg, migrations.FS, db.WithGoMigrations(gm...), db.WithOutput(io.Discard))
	require.NoError(t, err)
	require.NoError(t, m.Run(t.Context(), []string{db.MigrateUp}))
	require.NoError(t, m.Close())
	open := func(dsn string, platform bool) *db.DB {
		cfg := db.DefaultConfig("scheduler")
		cfg.DSN, cfg.Password, cfg.AllowPlatform = dsn, d.Password, platform
		cfg.TxMaxRetries = 0 // 不能用透明重试掩盖死锁。
		c, err := db.Open(t.Context(), cfg)
		require.NoError(t, err)
		t.Cleanup(c.Close)
		return c
	}
	app, platform := open(d.AppDSN, false), open(d.PlatformDSN, true)
	c := clock.NewFake(time.Unix(1712345678, 0).UTC())
	w := outbox.NewWriter(outbox.WriterOptions{Service: "scheduler", Clock: c})
	parts := func() *db.Partman {
		pm, err := db.NewPartman(open(d.MigratorDSN, false),
			migrations.PartitionSpecs(migrations.Roles{App: d.AppRole(), Platform: d.PlatformRole()}),
			db.WithPartmanClock(c))
		require.NoError(t, err)
		return pm
	}
	return &pgFixture{
		app: app, platform: platform, admin: admin, store: NewStore(app, w),
		due: NewDueStore(platform, c), clk: c, partman: parts,
	}
}

type nullIndex struct{ biz.NearIndex }

func (nullIndex) Add(context.Context, []biz.NearEntry) error { return nil }

type noMetrics struct{}

func (noMetrics) Operation(string, biz.Outcome, int) {}
func (noMetrics) IndexError(string)                  {}

func (d *pgFixture) registrar(quota int64) *biz.Registrar {
	return biz.NewRegistrar(biz.RegisterOptions{
		Tx: d.store, Repo: d.store, Clock: d.clk, Logger: slog.New(slog.DiscardHandler),
		IDs: idgen.V7{}, Metrics: noMetrics{}, Index: nullIndex{}, Quota: quota, Parallelism: 8,
	})
}

func explainTimerQuery(t *testing.T, tx *gorm.DB, query string, args ...any) string {
	t.Helper()
	var plan []string
	require.NoError(t, tx.Raw("EXPLAIN (ANALYZE, BUFFERS) "+query, args...).Scan(&plan).Error)
	for _, line := range plan {
		if prefix, _, ok := strings.Cut(line, "ANY ("); ok {
			line = prefix + "ANY (…)"
		}
		t.Log(line)
	}
	return strings.Join(plan, "\n")
}

// 副本时钟慢一分钟时，到期仍以主库为准，被升版和取消的到期消息都要补投。
func TestMaturityUsesPrimaryClock(t *testing.T) {
	d := openDatabase(t, deps.Postgres)
	ctx := t.Context()
	var now time.Time
	require.NoError(t, d.admin.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&now))
	d.clk.Set(now.Add(-time.Minute))
	reg := d.registrar(10)
	s := biz.Spec{TenantID: idgen.New(), Key: biz.Key{Kind: "debounce", Name: "a"}, FireAt: now}
	first, err := reg.Schedule(ctx, "processor", []biz.Spec{s})
	require.NoError(t, err)
	s.Version++
	second, err := reg.Schedule(ctx, "processor", []biz.Spec{s})
	require.NoError(t, err)
	_, err = reg.Cancel(ctx, "processor", []biz.Ref{{TenantID: s.TenantID, Key: s.Key}})
	require.NoError(t, err)
	var n int
	require.NoError(t, d.admin.QueryRow(ctx, "SELECT count(*) FROM mq_outbox WHERE id IN ($1,$2)",
		first[0].FireID, second[0].FireID).Scan(&n))
	require.Equal(t, 2, n)
}

func TestPostgres(t *testing.T) {
	for _, tc := range []struct {
		name string
		run  func(*testing.T, *pgFixture)
	}{
		{"roles", checkAccess},
		{"write", checkBulk},
		{"race", checkLockOrder},
		{"plans", checkPlans},
		{"quota", checkQuotaEstimators},
		{"publish", checkPublication},
		{"audit", checkAudits},
	} {
		t.Run(tc.name, func(t *testing.T) { tc.run(t, openDatabase(t, deps.Postgres)) })
	}
}

func checkAccess(t *testing.T, d *pgFixture) {
	ctx := t.Context()
	var ok bool
	err := d.admin.QueryRow(ctx, `
 SELECT relrowsecurity AND relforcerowsecurity AND obj_description(c.oid) IS NOT NULL
     AND bool_and(col_description(c.oid, a.attnum) IS NOT NULL)
 FROM pg_class c JOIN pg_attribute a ON a.attrelid=c.oid
 WHERE c.relname='timer' AND a.attnum>0 AND NOT a.attisdropped
 GROUP BY c.oid`).Scan(&ok)
	require.NoError(t, err)
	require.True(t, ok)
	a, b := idgen.New(), idgen.New()
	key := biz.Key{Kind: "d", Name: "n"}
	got, err := d.registrar(10).Schedule(ctx, "svc", []biz.Spec{
		{TenantID: a, Key: key, FireAt: d.clk.Now()}, {TenantID: b, Key: key, FireAt: d.clk.Now()},
	})
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.NoError(t, d.store.InTx(ctx, a, func(ctx context.Context) error {
		tx := d.app.Conn(ctx)
		var ids []uuid.UUID
		require.NoError(t, tx.Raw("SELECT tenant_id FROM timer").Scan(&ids).Error)
		require.Equal(t, []uuid.UUID{a}, ids)
		_, err := d.store.Lock(ctx, b, "svc", []biz.Key{key})
		require.ErrorIs(t, err, db.ErrTenantMismatch)
		_, err = d.store.Insert(ctx, []*biz.Timer{{TenantID: a}, {TenantID: b}})
		require.ErrorIs(t, err, db.ErrTenantMismatch)
		return nil
	}))
	for _, sql := range []string{
		"DELETE FROM timer", "UPDATE timer SET fire_at=now()", "UPDATE timer SET payload=''", "INSERT INTO timer DEFAULT VALUES",
		"UPDATE timer SET version=version+1", "SELECT id FROM mq_outbox",
	} {
		err = d.platform.InTx(db.AsPlatform(ctx), func(ctx context.Context) error { return d.platform.Conn(ctx).Exec(sql).Error })
		require.Equal(t, db.SQLStateInsufficientPriv, db.SQLState(err), sql)
	}
	require.ErrorIs(t, d.store.InTx(ctx, uuid.Nil, nil), db.ErrTenantMismatch)
	_, err = d.store.Lock(db.WithTenant(ctx, a.String()), a, "svc", []biz.Key{key})
	require.ErrorIs(t, err, db.ErrTenantRequired)
	_, err = d.store.Insert(ctx, nil)
	require.Error(t, err)
}

func checkBulk(t *testing.T, d *pgFixture) {
	ctx := t.Context()
	now := d.clk.Now()
	a := idgen.New()
	key := biz.Key{Kind: "debounce", Name: "n"}
	first := biz.Spec{TenantID: a, Key: key, FireAt: now.Add(-time.Second), Payload: []byte{0, 1, 2, 0xff}}
	reg := d.registrar(2)
	got, err := reg.Schedule(ctx, "svc", []biz.Spec{first})
	require.NoError(t, err)
	fire := got[0].FireID
	shard := key.Shard("svc", a)
	n, err := d.due.CountPending(ctx, shard)
	require.NoError(t, err)
	require.Equal(t, int64(1), n)
	next, found, err := d.due.NextFireTime(ctx, shard)
	require.NoError(t, err)
	require.True(t, found)
	require.Equal(t, first.FireAt, next)
	page, err := d.due.ListDue(ctx, shard, time.Time{}, biz.Cursor{}, 10)
	require.NoError(t, err)
	require.Len(t, page.Rows, 1)
	row := page.Rows[0]
	require.Equal(t, fire, row.FireID)
	require.Equal(t, first.Payload, row.Payload)
	require.Equal(t, now, row.ScheduledAt)
	page, err = d.due.ListDue(ctx, shard, page.Cutoff, biz.Cursor{FireAt: next, ID: row.ID}, 1)
	require.NoError(t, err)
	require.Empty(t, page.Rows)
	refs := []biz.FiredRef{{ID: row.ID, FireID: fire}}
	require.NoError(t, d.store.InTx(ctx, a, func(ctx context.Context) error {
		locked, err := d.store.Lock(ctx, a, "svc", []biz.Key{key})
		require.NoError(t, err)
		require.Equal(t, row, locked[0])
		marked, err := d.due.MarkFired(ctx, refs, now)
		require.NoError(t, err)
		require.Empty(t, marked)
		return nil
	}))
	// 旧页已读出、尚未标记时，同版再登记不能改内容，也不能让标记失败。
	changed := first
	changed.FireAt, changed.Payload = now.Add(time.Hour), []byte("changed")
	got, err = reg.Schedule(ctx, "svc", []biz.Spec{changed, first})
	require.NoError(t, err)
	ended := biz.Result{Outcome: biz.Superseded, CurrentVersion: first.Version}
	require.Equal(t, []biz.Result{ended, ended}, got)
	first.Version++
	got, err = reg.Schedule(ctx, "svc", []biz.Spec{first})
	require.NoError(t, err)
	require.Equal(t, biz.Replaced, got[0].Outcome)
	marked, err := d.due.MarkFired(ctx, refs, now)
	require.NoError(t, err)
	require.Empty(t, marked)
	var subject string
	require.NoError(t, d.admin.QueryRow(ctx, "SELECT subject FROM mq_outbox WHERE id=$1", fire).Scan(&subject))
	require.Equal(t, "timer.svc.debounce", subject)
	refs[0].FireID = got[0].FireID
	marked, err = d.due.MarkFired(ctx, refs, now)
	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{row.ID}, marked)
	_, found, err = d.due.NextFireTime(ctx, shard)
	require.NoError(t, err)
	require.False(t, found)
	checkPurge(t, d, first, reg, row)
}

func checkPurge(t *testing.T, d *pgFixture, first biz.Spec, reg *biz.Registrar, row *biz.Timer) {
	ctx := t.Context()
	d.clk.Advance(biz.Retention + time.Second)
	before := d.clk.Now().Add(-biz.Retention)
	ended, err := d.due.ListEnded(ctx, row.Shard, before, 10)
	require.NoError(t, err)
	require.Len(t, ended, 1)
	require.Equal(t, row.ID, ended[0].ID)
	require.Equal(t, first.TenantID, ended[0].TenantID)
	first.Version++
	_, err = reg.Schedule(ctx, "svc", []biz.Spec{first})
	require.NoError(t, err)
	require.NoError(t, d.store.InTx(ctx, first.TenantID, func(ctx context.Context) error {
		n, err := d.store.DeleteEnded(ctx, first.TenantID, []uuid.UUID{row.ID}, before)
		require.Zero(t, n)
		return err
	}))
	other := biz.Key{Kind: "other", Name: "new"}
	refs := []biz.Ref{
		{TenantID: first.TenantID, Key: first.Key},
		{TenantID: first.TenantID, Key: other, MaxVersion: new(int64(3))},
	}
	got, err := reg.Cancel(ctx, "svc", refs)
	require.NoError(t, err)
	require.Equal(t, biz.CancelSucceeded, got[0].Outcome)
	require.Equal(t, biz.NotFound, got[1].Outcome)
	require.NoError(t, d.store.InTx(ctx, first.TenantID, func(ctx context.Context) error {
		rows, err := d.store.Lock(ctx, first.TenantID, "svc", []biz.Key{first.Key, other})
		require.NoError(t, err)
		require.Len(t, rows, 2)
		for _, r := range rows {
			require.Empty(t, r.Payload)
			require.Equal(t, biz.Canceled, r.State)
			require.Equal(t, r.Key == other, r.FireID == uuid.Nil)
		}
		n, err := d.store.DeleteEnded(ctx, first.TenantID, []uuid.UUID{row.ID}, d.clk.Now().Add(time.Second))
		require.Equal(t, int64(1), n)
		return err
	}))
}

func checkLockOrder(t *testing.T, d *pgFixture) {
	tenant := idgen.New()
	// 到期以主库时刻为准，夹具时钟须与它一致，各版本才都处于未到期。
	var now time.Time
	require.NoError(t, d.admin.QueryRow(t.Context(), "SELECT clock_timestamp()").Scan(&now))
	d.clk.Set(now.UTC())
	reg := d.registrar(1000)
	specs := make([]biz.Spec, 32)
	for i := range specs {
		specs[i] = biz.Spec{TenantID: tenant, Key: biz.Key{Kind: "k", Name: fmt.Sprint(i)}, FireAt: d.clk.Now().Add(time.Hour)}
	}
	for round := range 3 {
		for i := range specs {
			specs[i].Version = int64(round)
		}
		var g errgroup.Group
		if round == 2 {
			raceCleanup(t, d, reg, specs, &g)
		}
		var results [8][]biz.Result
		for i := range 8 {
			g.Go(func() error {
				items := slices.Clone(specs)
				if i%2 == 0 {
					slices.Reverse(items)
				}
				ctx, cancel := context.WithTimeout(t.Context(), time.Second)
				defer cancel()
				got, err := reg.Schedule(ctx, "svc", items)
				if i%2 == 0 {
					slices.Reverse(got)
				}
				results[i] = got
				return err
			})
		}
		require.NoError(t, g.Wait())
		for j := range specs {
			// 同一版本并发登记时只有一方生效，各方得到同一个 ID。
			var applied int
			for i := range results {
				require.Equal(t, results[0][j].FireID, results[i][j].FireID)
				if results[i][j].Outcome != biz.Unchanged {
					applied++
				}
			}
			require.Equal(t, 1, applied)
		}
	}
	var n int
	require.NoError(t, d.admin.QueryRow(t.Context(), "SELECT count(*) FROM timer WHERE version=2").Scan(&n))
	require.Equal(t, len(specs), n)
	var deadlocks int
	require.NoError(t, d.admin.QueryRow(t.Context(),
		"SELECT deadlocks FROM pg_stat_database WHERE datname=current_database()").Scan(&deadlocks))
	require.Zero(t, deadlocks)
}

func checkPlans(t *testing.T, d *pgFixture) {
	ctx := t.Context()
	tenant := idgen.New()
	_, err := d.admin.Exec(ctx, `
 INSERT INTO timer (id, tenant_id, owner, kind, timer_key, shard, version, state, fire_id,
   fire_at, scheduled_at, created_by, updated_by)
 SELECT gen_random_uuid(), $1, 'svc', 'k', n::text, n%16, 1, 'pending', gen_random_uuid(),
   now(), now(), 's', 's' FROM generate_series(1,100000) n`, tenant)
	require.NoError(t, err)
	_, err = d.admin.Exec(ctx, "ANALYZE timer")
	require.NoError(t, err)
	require.NoError(t, d.platform.InTx(db.AsPlatform(ctx), func(ctx context.Context) error {
		var plan []string
		err := d.platform.Conn(ctx).Raw("EXPLAIN "+dueSQL+dueOrderSQL, 1, time.Unix(1999999999, 0), 500).Scan(&plan).Error
		require.NoError(t, err)
		explain := strings.Join(plan, "\n")
		require.Contains(t, explain, "idx_timer_shard_fire_at_id")
		require.NotContains(t, explain, "Sort")
		return nil
	}))
	// 在统计信息反映的大租户和未出现在统计中的新租户上分别检查。
	checkLockPlans(t, d, tenant)
	checkLockPlans(t, d, idgen.New())
	checkBacklogPlans(t, d)
}

// checkBacklogPlans 复现平时几乎没有未结束的定时器、随后突然积压的情形：统计信息仍认为没有未结束的行，
// 标记必须按主键定位，到期扫描与下一个到期时刻必须按到期顺序读取，都不能扫描全部未结束的行。
func checkBacklogPlans(t *testing.T, d *pgFixture) {
	t.Helper()
	ctx := t.Context()
	for _, sql := range []string{
		"ALTER TABLE timer SET (autovacuum_enabled = false)",
		"UPDATE timer SET state = 'fired', ended_at = now() WHERE state = 'pending'",
		"VACUUM ANALYZE timer",
		`INSERT INTO timer (id, tenant_id, owner, kind, timer_key, shard, version, state, fire_id,
   fire_at, scheduled_at, created_by, updated_by)
 SELECT gen_random_uuid(), gen_random_uuid(), 'svc', 'k', 'x' || n, n%16, 1, 'pending', gen_random_uuid(),
   now(), now(), 's', 's' FROM generate_series(1,20000) n`,
	} {
		_, err := d.admin.Exec(ctx, sql)
		require.NoError(t, err)
	}
	for _, size := range []int{1, 16, 500} {
		ids := make([]uuid.UUID, size)
		for i := range ids {
			ids[i] = idgen.New()
		}
		now := d.clk.Now()
		var plan []string
		require.NoError(t, d.platform.InTx(db.AsPlatform(ctx), func(ctx context.Context) error {
			return d.platform.Conn(ctx).Raw("EXPLAIN "+markSQL, db.Array(ids), db.Array(ids), now, now).Scan(&plan).Error
		}))
		explain := strings.Join(plan, "\n")
		require.Equal(t, 2, strings.Count(explain, "Index Scan using pk_timer"), explain)
		require.NotContains(t, explain, "Seq Scan")
	}
	cutoff := time.Unix(1999999999, 0)
	for _, q := range []struct {
		sql  string
		args []any
	}{
		{dueSQL + dueOrderSQL, []any{1, cutoff, 500}},
		{dueSQL + dueAfterSQL + dueOrderSQL, []any{1, cutoff, time.Unix(1, 0), idgen.New(), 500}},
		{nextSQL, []any{1}},
	} {
		require.NoError(t, d.due.scanInOrder(ctx, func(tx *gorm.DB) error {
			explain := explainTimerQuery(t, tx, q.sql, q.args...)
			require.Contains(t, explain, "using idx_timer_shard_fire_at_id", explain)
			require.NotContains(t, explain, "Sort", explain)
			return nil
		}))
	}
	checkDueLockPlans(t, d)
}

// 使用生产平台角色，实际锁住候选页中的行，以免空查主键漏掉行锁代价。
func checkDueLockPlans(t *testing.T, d *pgFixture) {
	t.Helper()
	page, err := d.due.ListDue(t.Context(), 1, time.Time{}, biz.Cursor{}, 500)
	require.NoError(t, err)
	require.Len(t, page.Rows, 500)
	ids := make([]uuid.UUID, len(page.Rows))
	for i, row := range page.Rows {
		ids[i] = row.ID
	}
	for _, size := range []int{1, 16, 500} {
		require.NoError(t, d.platform.InTx(db.AsPlatform(t.Context()), func(ctx context.Context) error {
			tx := d.platform.Conn(ctx)
			require.NoError(t, tx.Exec("SET LOCAL enable_sort = off").Error)
			explain := explainTimerQuery(t, tx, lockDueSQL, db.Array(ids[:size]))
			require.Contains(t, explain, "LockRows")
			require.Contains(t, explain, "Index Scan using pk_timer")
			require.Contains(t, explain, "Index Cond:")
			require.NotContains(t, explain, "Seq Scan")
			require.Contains(t, explain, fmt.Sprintf("rows=%d loops=1", size))
			return nil
		}))
	}
}

func checkLockPlans(t *testing.T, d *pgFixture, tenant uuid.UUID) {
	t.Helper()
	require.NoError(t, d.store.InTx(t.Context(), tenant, func(ctx context.Context) error {
		keys := make([]biz.Key, 500)
		for i := range keys {
			keys[i] = biz.Key{Kind: "k", Name: fmt.Sprint(i + 1)}
		}
		for _, size := range []int{1, 8, 500} {
			query, args := lockQuery(tenant, "svc", keys[:size])
			var plan []string
			require.NoError(t, d.app.Conn(ctx).Raw("EXPLAIN "+query, args...).Scan(&plan).Error)
			explain := strings.Join(plan, "\n")
			require.Contains(t, explain, "uk_timer_tenant_id_owner_kind_timer_key")
			require.NotContains(t, explain, "Merge Join")
			require.NotContains(t, explain, "Seq Scan")
			require.Equal(t, 1, strings.Count(explain, "LockRows"), explain)
			// 唯一索引必须用上完整身份。仅按租户扫描再对业务键做过滤会把批量登记拖慢到秒级。
			checkPointLookups(t, plan, size)
		}
		return nil
	}))
}

func checkPointLookups(t *testing.T, plan []string, size int) {
	t.Helper()
	count := 0
	for _, line := range plan {
		if !strings.Contains(line, "Index Cond:") {
			continue
		}
		count++
		// 锁行阶段允许走主键或完整的身份唯一键，不能只匹配租户前缀。
		if !strings.Contains(line, "(id = k.id)") {
			require.Regexp(t, `Index Cond: .*tenant_id = .*owner = .*kind = .*timer_key = `, line)
		}
	}
	if size == 1 {
		require.Equal(t, 1, count)
		return
	}
	require.Equal(t, 2, count)
	explain := strings.Join(plan, "\n")
	require.Contains(t, explain, "Sort Key:")
	require.Contains(t, explain, "CTE Scan on keys")
}

// raceCleanup 在反向登记相同身份前令所有旧行过期，安排两个清理事务与重新登记争抢同一批行。
func raceCleanup(t *testing.T, d *pgFixture, reg *biz.Registrar, specs []biz.Spec, g *errgroup.Group) {
	t.Helper()
	tenant := specs[0].TenantID
	refs := make([]biz.Ref, len(specs))
	for i, spec := range specs {
		refs[i] = biz.Ref{TenantID: tenant, Key: spec.Key}
	}
	_, err := reg.Cancel(t.Context(), "svc", refs)
	require.NoError(t, err)
	d.clk.Advance(biz.Retention + time.Second)
	before := d.clk.Now().Add(-biz.Retention)
	var ids []uuid.UUID
	for shard := range biz.ShardCount {
		rows, err := d.due.ListEnded(t.Context(), shard, before, 100)
		require.NoError(t, err)
		for _, row := range rows {
			ids = append(ids, row.ID)
		}
	}
	require.Len(t, ids, len(specs))
	for range 2 {
		g.Go(func() error {
			return d.store.InTx(t.Context(), tenant, func(ctx context.Context) error {
				_, err := d.store.DeleteEnded(ctx, tenant, ids, before)
				return err
			})
		})
	}
}

func checkQuotaEstimators(t *testing.T, d *pgFixture) {
	const limit = 100
	var estimators [4]*biz.Registrar
	for i := range estimators {
		estimators[i] = d.registrar(limit)
	}
	tenant := idgen.New()
	serial := 0
	insert := func(r *biz.Registrar, n int) int {
		specs := make([]biz.Spec, n)
		for i := range specs {
			serial++
			specs[i] = biz.Spec{TenantID: tenant, Key: biz.Key{Kind: "q", Name: fmt.Sprint(serial)}, FireAt: d.clk.Now().Add(time.Hour)}
		}
		results, err := r.Schedule(t.Context(), "svc", specs)
		require.NoError(t, err)
		var accepted int
		for _, res := range results {
			if res.Outcome == biz.Created {
				accepted++
			} else {
				require.Equal(t, biz.QuotaExceeded, res.Outcome)
			}
		}
		return accepted
	}
	// 先达到 80% 再错开各副本的计数时刻。每 200ms 向热点副本提交四条，另一个副本提交一条。
	require.Equal(t, 80, insert(d.registrar(limit), 80))
	for _, e := range estimators {
		require.Equal(t, 1, insert(e, 1))
		d.clk.Advance(200 * time.Millisecond)
	}
	accepted := 84
	for i := range 10 {
		accepted += insert(estimators[0], 4)
		accepted += insert(estimators[1+i%3], 1)
		d.clk.Advance(200 * time.Millisecond)
	}
	// 四个本地估计值并不同步。实际超出量不得大于一个有效期内登记的 25 条。
	require.GreaterOrEqual(t, accepted, limit)
	require.LessOrEqual(t, accepted, limit+25)
	d.clk.Advance(time.Second)
	for _, e := range estimators {
		require.Zero(t, insert(e, 1))
	}
	var pending int
	require.NoError(t, d.admin.QueryRow(t.Context(), "SELECT count(*) FROM timer WHERE state='pending'").Scan(&pending))
	require.Equal(t, accepted, pending)
}
