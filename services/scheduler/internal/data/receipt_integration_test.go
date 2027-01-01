//go:build integration

package data

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/scheduler/internal/biz"
)

func intentFixture(t *testing.T) (*pgFixture, biz.Intent) {
	t.Helper()
	d := openDatabase(t, deps.Postgres)
	var now time.Time
	require.NoError(t, d.admin.QueryRow(t.Context(), "SELECT clock_timestamp()").Scan(&now))
	d.clk.Set(now.UTC())
	return d, biz.Intent{
		IntentID: idgen.NewV7At(now), TenantID: idgen.New(), Key: biz.Key{Kind: "resend", Name: "cmd"},
		Version: 5, Payload: []byte("a"), FireAt: now.UTC(),
	}
}

func checkReceiptCounts(t *testing.T, d *pgFixture, timers, receipts, supplemental int) {
	t.Helper()
	var a, b, c, reserved int
	require.NoError(t, d.admin.QueryRow(t.Context(), `SELECT (SELECT count(*) FROM timer),
		(SELECT count(*) FROM timer_receipt),
		(SELECT count(*) FROM mq_outbox),
		(SELECT count(*) FROM timer_receipt WHERE outcome='reserved')`).Scan(&a, &b, &c, &reserved))
	require.Equal(t, []int{timers, receipts, supplemental, 0}, []int{a, b, c, reserved})
}

func TestIntentReplay(t *testing.T) {
	d, a := intentFixture(t)
	ctx := t.Context()
	b := a
	b.IntentID, b.Payload = idgen.New(), []byte("b")
	items := []biz.Intent{a, b, a}
	first, err := d.registrar(1).ScheduleIntents(ctx, "command", items)
	require.NoError(t, err)
	require.Equal(t, biz.Created, first[0].Outcome)
	require.Equal(t, biz.Replaced, first[1].Outcome)
	require.NotEqual(t, first[0].FireID, first[1].FireID)
	superseded := biz.Result{Outcome: biz.Superseded, CurrentVersion: a.Version}
	require.Equal(t, superseded, first[2])
	checkReceiptCounts(t, d, 1, 2, 1)
	var old, active uuid.UUID
	require.NoError(t, d.admin.QueryRow(ctx, "SELECT id, (SELECT fire_id FROM timer) FROM mq_outbox").Scan(&old, &active))
	require.Equal(t, first[0].FireID, old)
	require.Equal(t, first[1].FireID, active)
	// 整批丢回复后调度到另一副本，traceparent 与微秒以下的精度不影响原意图。
	items[1].TraceParent = "other"
	items[1].FireAt = b.FireAt.Add(999 * time.Nanosecond)
	r := d.registrar(1)
	retried, err := r.ScheduleIntents(ctx, "command", items)
	require.NoError(t, err)
	require.Equal(t, []biz.Result{
		superseded,
		{Outcome: biz.Unchanged, FireID: active, CurrentVersion: b.Version},
		superseded,
	}, retried)
	conflict := b
	conflict.Key.Name = "new"
	fresh := conflict
	fresh.IntentID = idgen.New()
	_, err = r.ScheduleIntents(ctx, "command", []biz.Intent{fresh, conflict})
	require.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	require.Contains(t, errorx.From(err).Metadata(), "field.intents[1].intent_id")
	checkReceiptCounts(t, d, 1, 2, 1)
	// 改回 A 是新的意图。ScheduleTimers 不接受同版改内容，不影响当前这一条。
	a.IntentID = idgen.New()
	results, err := r.ScheduleIntents(ctx, "command", []biz.Intent{a})
	require.NoError(t, err)
	require.Equal(t, biz.Replaced, results[0].Outcome)
	require.NotEqual(t, old, results[0].FireID)
	results, err = r.Schedule(ctx, "command", []biz.Spec{b.Spec})
	require.NoError(t, err)
	require.Equal(t, superseded, results[0])
	results, err = r.ScheduleIntents(ctx, "command", []biz.Intent{b})
	require.NoError(t, err)
	require.Equal(t, superseded, results[0])
	checkReceiptCounts(t, d, 1, 3, 2)
}

func TestIntentAtomicity(t *testing.T) {
	d, a := intentFixture(t)
	ctx := t.Context()
	r := d.registrar(10)
	got, err := r.ScheduleIntents(ctx, "command", []biz.Intent{a})
	require.NoError(t, err)
	b := a
	b.IntentID, b.Payload = idgen.New(), []byte("b")
	// 分别在补投写入、回执结算、提交时失败，不能留下新行、半成品回执或重复补投。
	for _, ddl := range []struct{ table, constraint string }{
		{"mq_outbox", "CHECK (false)"},
		{"timer_receipt", "CHECK (outcome <> 'replaced')"},
		{"timer_receipt", "UNIQUE(tenant_id) DEFERRABLE INITIALLY DEFERRED"},
	} {
		_, err = d.admin.Exec(ctx, "ALTER TABLE "+ddl.table+" ADD CONSTRAINT fail_write "+ddl.constraint)
		require.NoError(t, err)
		_, err = r.ScheduleIntents(ctx, "command", []biz.Intent{b})
		require.ErrorIs(t, err, biz.ErrUnavailable)
		checkReceiptCounts(t, d, 1, 1, 0)
		_, err = d.admin.Exec(ctx, "ALTER TABLE "+ddl.table+" DROP CONSTRAINT fail_write")
		require.NoError(t, err)
		prev, err := r.ScheduleIntents(ctx, "command", []biz.Intent{a})
		require.NoError(t, err)
		require.Equal(t, got[0].FireID, prev[0].FireID)
	}
	changed, err := r.ScheduleIntents(ctx, "command", []biz.Intent{b})
	require.NoError(t, err)
	require.Equal(t, biz.Replaced, changed[0].Outcome)
	checkReceiptCounts(t, d, 1, 2, 1)
}

func TestIntentScopesAndQuota(t *testing.T) {
	d, a := intentFixture(t)
	ctx := t.Context()
	r := d.registrar(1)
	b, c := a, a
	b.TenantID = idgen.New()
	c.IntentID, c.Key.Name = idgen.New(), "next"
	got, err := r.ScheduleIntents(ctx, "command", []biz.Intent{a, b, c, c})
	require.NoError(t, err)
	require.Equal(t, biz.Created, got[0].Outcome)
	require.Equal(t, biz.Created, got[1].Outcome)
	require.NotEqual(t, got[0].FireID, got[1].FireID)
	require.Equal(t, biz.QuotaExceeded, got[2].Outcome)
	require.Equal(t, got[2], got[3])
	other, err := r.ScheduleIntents(ctx, "processor", []biz.Intent{a})
	require.NoError(t, err)
	require.Equal(t, biz.Created, other[0].Outcome)
	checkReceiptCounts(t, d, 3, 3, 0)
	_, err = r.Cancel(ctx, "command", []biz.Ref{{TenantID: a.TenantID, Key: a.Key}})
	require.NoError(t, err)
	d.clk.Advance(time.Second)
	got, err = r.ScheduleIntents(ctx, "command", []biz.Intent{c, a})
	require.NoError(t, err)
	require.Equal(t, biz.Created, got[0].Outcome)
	require.Equal(t, biz.Superseded, got[1].Outcome)
	checkReceiptCounts(t, d, 4, 4, 1)
}

type partialIntentTx struct {
	*Store
	first     uuid.UUID
	committed chan struct{}
}

func (tx partialIntentTx) InTx(ctx context.Context, tenant uuid.UUID, fn func(context.Context) error) error {
	if tenant == tx.first {
		defer close(tx.committed)
		return tx.Store.InTx(ctx, tenant, fn)
	}
	select {
	case <-tx.committed:
		return errors.New("另一租户提交后本组连接中断")
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestIntentPartialCommit(t *testing.T) {
	d, a := intentFixture(t)
	ctx := t.Context()
	b := a
	b.TenantID = idgen.New()
	unreliable := biz.NewRegistrar(biz.RegisterOptions{
		Tx: partialIntentTx{d.store, a.TenantID, make(chan struct{})}, Repo: d.store,
		Clock: d.clk, Logger: slog.New(slog.DiscardHandler), IDs: idgen.V7{}, Metrics: noMetrics{},
		Index: nullIndex{}, Quota: 10, Parallelism: 2,
	})
	items := []biz.Intent{a, b}
	_, err := unreliable.ScheduleIntents(ctx, "command", items)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	checkReceiptCounts(t, d, 1, 1, 0)

	// 同版改动先提交，旧意图的迟到重试不能把新载荷覆盖掉。
	next := a
	next.IntentID, next.Payload = idgen.New(), []byte("new")
	newer, err := d.registrar(10).ScheduleIntents(ctx, "command", []biz.Intent{next})
	require.NoError(t, err)
	got, err := d.registrar(10).ScheduleIntents(ctx, "command", items)
	require.NoError(t, err)
	require.Equal(t, biz.Superseded, got[0].Outcome)
	require.Equal(t, biz.Created, got[1].Outcome)
	var active uuid.UUID
	require.NoError(t, d.admin.QueryRow(ctx, "SELECT fire_id FROM timer WHERE tenant_id=$1", a.TenantID).Scan(&active))
	require.Equal(t, newer[0].FireID, active)
	checkReceiptCounts(t, d, 2, 3, 1)
}

func TestConcurrentIntentClaims(t *testing.T) {
	d, a := intentFixture(t)
	items := make([]biz.Intent, 32)
	for i := range items {
		items[i] = a
		items[i].Key.Name, items[i].IntentID = fmt.Sprint(i), idgen.New()
	}
	var g errgroup.Group
	var results [8][]biz.Result
	for i := range results {
		g.Go(func() error {
			batch := slices.Clone(items)
			if i%2 == 0 {
				slices.Reverse(batch)
			}
			got, err := d.registrar(100).ScheduleIntents(t.Context(), "command", batch)
			if i%2 == 0 {
				slices.Reverse(got)
			}
			results[i] = got
			return err
		})
	}
	require.NoError(t, g.Wait())
	for j := range items {
		var created int
		for i := range results {
			require.Equal(t, results[0][j].FireID, results[i][j].FireID)
			if results[i][j].Outcome == biz.Created {
				created++
			} else {
				require.Equal(t, biz.Unchanged, results[i][j].Outcome)
			}
		}
		require.Equal(t, 1, created)
	}
	checkReceiptCounts(t, d, len(items), len(items), 0)
}

func TestIntentExpiry(t *testing.T) {
	d, a := intentFixture(t)
	ctx := t.Context()
	r := d.registrar(2)
	now := d.clk.Now()
	a.IntentID = idgen.NewV7At(now.Add(-24 * time.Hour))
	_, err := r.ScheduleIntents(ctx, "command", []biz.Intent{a})
	require.NoError(t, err)
	var id uuid.UUID
	var expires time.Time
	require.NoError(t, d.admin.QueryRow(ctx, "SELECT id, expires_at FROM timer_receipt").Scan(&id, &expires))
	require.False(t, expires.Before(now.Add(24*time.Hour)))
	shard := a.Key.Shard("command", a.TenantID)
	rows, err := d.due.ListExpiredReceipts(ctx, shard, 5)
	require.NoError(t, err)
	require.Empty(t, rows)
	remove := func(want int64) {
		t.Helper()
		require.NoError(t, d.store.InTx(ctx, a.TenantID, func(tx context.Context) error {
			n, err := d.store.DeleteReceipts(tx, a.TenantID, []uuid.UUID{id})
			require.NoError(t, err)
			require.Equal(t, want, n)
			return nil
		}))
	}
	remove(0)
	// 测试库模拟两道截止都已过去，清理后旧请求仍不得重新占位。
	a.IntentID = idgen.NewV7At(now.Add(-26 * time.Hour))
	_, err = d.admin.Exec(ctx, "UPDATE timer_receipt SET expires_at=$1, intent_id=$2", now.Add(-time.Hour), a.IntentID)
	require.NoError(t, err)
	rows, err = d.due.ListExpiredReceipts(ctx, shard, 5)
	require.NoError(t, err)
	require.Equal(t, []biz.EndedRef{{ID: id, TenantID: a.TenantID}}, rows)
	remove(1)
	a.Payload = []byte("late")
	_, err = r.ScheduleIntents(ctx, "command", []biz.Intent{a})
	require.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	checkReceiptCounts(t, d, 1, 0, 0)
	err = d.platform.InTx(db.AsPlatform(ctx), func(ctx context.Context) error {
		return d.platform.Conn(ctx).Exec("SELECT digest FROM timer_receipt").Error
	})
	require.Equal(t, db.SQLStateInsufficientPriv, db.SQLState(err))
}

func fillReceipts(t *testing.T, d *pgFixture, tenant uuid.UUID) []uuid.UUID {
	t.Helper()
	ctx := t.Context()
	// 统计信息停留在空表。用实际占位和回写语句构造单一租户积压，计入 UPDATE 留下的空间。
	for _, sql := range []string{"ALTER TABLE timer_receipt SET (autovacuum_enabled=false)", "ANALYZE timer_receipt"} {
		_, err := d.admin.Exec(ctx, sql)
		require.NoError(t, err)
	}
	ids := make([]uuid.UUID, 0, 20000)
	for page := range 40 {
		at := d.clk.Now().Add(-26*time.Hour + time.Duration(page)*time.Second)
		claims, rows := make([]biz.IntentClaim, 500), make([]biz.Receipt, 500)
		for i := range claims {
			id := idgen.NewV7At(at)
			ids = append(ids, id)
			claims[i] = biz.IntentClaim{IntentID: id, Shard: i % biz.ShardCount, ExpiresAt: at.Add(25 * time.Hour)}
			rows[i] = biz.Receipt{IntentID: id, Outcome: biz.Created, CurrentVersion: 1, FireID: idgen.NewV7At(at)}
		}
		require.NoError(t, d.store.InTx(ctx, tenant, func(ctx context.Context) error {
			known, err := d.store.ClaimIntents(ctx, tenant, "command", claims, at)
			require.NoError(t, err)
			require.Empty(t, known)
			return d.store.FinishIntents(ctx, tenant, "command", rows, at, at.Add(biz.Retention))
		}))
	}
	return ids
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

func TestReceiptPlans(t *testing.T) {
	d, a := intentFixture(t)
	ctx, tenant := t.Context(), a.TenantID
	ids := fillReceipts(t, d, tenant)
	require.NoError(t, d.due.scanInOrder(ctx, func(tx *gorm.DB) error {
		explain := explainTimerQuery(t, tx, expiredReceiptsSQL, 1, 1000)
		require.Contains(t, explain, "using idx_timer_receipt_shard_expires_at_id")
		require.NotContains(t, explain, "Sort")
		require.Contains(t, explain, "rows=1000 loops=1")
		return nil
	}))
	candidates, err := d.due.ListExpiredReceipts(ctx, 1, 1000)
	require.NoError(t, err)
	require.Len(t, candidates, 1000)
	expired := make([]uuid.UUID, len(candidates))
	for i, row := range candidates {
		expired[i] = row.ID
	}
	_, err = d.admin.Exec(ctx, "ANALYZE timer_receipt")
	require.NoError(t, err)
	require.NoError(t, d.store.InTx(ctx, tenant, func(ctx context.Context) error {
		tx := d.app.Conn(ctx)
		var rls bool
		var n, table, indexes int64
		require.NoError(t, tx.Raw(`SELECT row_security_active('timer_receipt'), count(*),
			pg_table_size('timer_receipt'), pg_indexes_size('timer_receipt') FROM timer_receipt`).
			Row().Scan(&rls, &n, &table, &indexes))
		require.True(t, rls)
		require.EqualValues(t, len(ids), n)
		t.Logf("回执 %d 行，表 %d B，索引 %d B，平均 %.1f B/行", n, table, indexes, float64(table+indexes)/float64(n))
		for _, size := range []int{1, 500} {
			plan := explainTimerQuery(t, tx, readReceiptsSQL, tenant, "command", db.Array(ids[:size]))
			require.Contains(t, plan, fmt.Sprintf("rows=%d loops=1", size))
			require.Contains(t, plan, "uk_timer_receipt_tenant_id_owner_intent_id")
		}
		plan := explainTimerQuery(t, tx, deleteReceiptsSQL, tenant, db.Array(expired), tenant)
		require.Contains(t, plan, "rows=1000 loops=1")
		require.NotContains(t, plan, "Seq Scan")
		require.Equal(t, 2, strings.Count(plan, "using pk_timer_receipt"))
		return nil
	}))
	checkReceiptCounts(t, d, 0, len(ids)-len(expired), 0)
}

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

func TestIntentClockSkew(t *testing.T) {
	d, item := intentFixture(t)
	ctx, now := t.Context(), d.clk.Now()
	item.FireAt = now.Add(biz.MaxDelay)
	first, err := d.registrar(10).ScheduleIntents(ctx, "command", []biz.Intent{item})
	require.NoError(t, err)
	// 慢两分钟的副本不得拒绝已提交请求，也不能按自己的时钟拒绝主库仍可接受的新请求。
	d.clk = clock.NewFake(now.Add(-2 * time.Minute))
	fresh := item
	fresh.IntentID, fresh.Key.Name = idgen.New(), "fresh"
	got, err := d.registrar(10).ScheduleIntents(ctx, "command", []biz.Intent{item, fresh})
	require.NoError(t, err)
	require.Equal(t, first[0].FireID, got[0].FireID)
	require.Equal(t, biz.Unchanged, got[0].Outcome)
	require.Equal(t, biz.Created, got[1].Outcome)
	// 快两分钟的副本也不能把主库窗口以外的新意图放进来。
	d.clk = clock.NewFake(now.Add(2 * time.Minute))
	late := item
	late.IntentID, late.FireAt = idgen.New(), item.FireAt.Add(time.Minute)
	_, err = d.registrar(10).ScheduleIntents(ctx, "command", []biz.Intent{item, late})
	require.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	require.Contains(t, errorx.From(err).Metadata(), "field.intents[1].timer.fire_time")
	checkReceiptCounts(t, d, 2, 2, 0)
}
