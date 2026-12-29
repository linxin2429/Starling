//go:build integration

package data

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/scheduler/internal/biz"
)

func TestDueWaitTimeout(t *testing.T) {
	d := openDatabase(t, deps.Postgres)
	ctx := t.Context()
	key, tenant := biz.Key{Kind: "k", Name: "n"}, idgen.New()
	shard := key.Shard("svc", tenant)
	spec := biz.Spec{TenantID: tenant, Key: key, FireAt: d.clk.Now()}
	registered, err := d.registrar(10).Schedule(ctx, "svc", []biz.Spec{spec})
	require.NoError(t, err)
	require.NoError(t, d.platform.Ping(ctx))
	require.NoError(t, d.store.InTx(ctx, tenant, func(ctx context.Context) error {
		rows, err := d.store.Lock(ctx, tenant, "svc", []biz.Key{key})
		require.NoError(t, err)
		require.Len(t, rows, 1)
		// 使用另一连接的独立平台事务。锁超时必须上报，不能把正在登记的行当成空页。
		page, err := d.due.ListDue(ctx, shard, time.Time{}, biz.Cursor{}, 10)
		require.Equal(t, db.SQLStateLockNotAvailable, db.SQLState(err))
		require.Empty(t, page)
		return nil
	}))
	page, err := d.due.ListDue(ctx, shard, time.Time{}, biz.Cursor{}, 10)
	require.NoError(t, err)
	require.Len(t, page.Rows, 1)
	require.Equal(t, registered[0].FireID, page.Rows[0].FireID)
}

func TestDueReadBeforeIntent(t *testing.T) {
	d, a := intentFixture(t)
	ctx := t.Context()
	reg := d.registrar(10)
	shard := a.Key.Shard("command", a.TenantID)
	first, err := reg.ScheduleIntents(ctx, "command", []biz.Intent{a})
	require.NoError(t, err)
	page, err := d.due.ListDue(ctx, shard, time.Time{}, biz.Cursor{}, 10)
	require.NoError(t, err)
	require.Len(t, page.Rows, 1)
	old := page.Rows[0]
	require.Equal(t, first[0].FireID, old.FireID)

	// 旧页已在副本内。替换使用新 ID，补投沿用旧 ID，迟到的标记不能结束新行。
	b := a
	b.IntentID, b.Payload = idgen.New(), []byte("b")
	second, err := reg.ScheduleIntents(ctx, "command", []biz.Intent{b})
	require.NoError(t, err)
	require.Equal(t, biz.Replaced, second[0].Outcome)
	require.NotEqual(t, old.FireID, second[0].FireID)
	var supplement uuid.UUID
	require.NoError(t, d.admin.QueryRow(ctx, "SELECT id FROM mq_outbox").Scan(&supplement))
	require.Equal(t, old.FireID, supplement)
	marked, err := d.due.MarkFired(ctx, []biz.FiredRef{{ID: old.ID, FireID: old.FireID}}, d.clk.Now())
	require.NoError(t, err)
	require.Empty(t, marked)
	next, err := d.due.ListDue(ctx, shard, time.Time{}, biz.Cursor{}, 10)
	require.NoError(t, err)
	require.Len(t, next.Rows, 1)
	require.Equal(t, second[0].FireID, next.Rows[0].FireID)
	require.Equal(t, b.Payload, next.Rows[0].Payload)
	require.Equal(t, a.Payload, old.Payload)
	checkReceiptCounts(t, d, 1, 2, 1)
}

func TestDueRechecksLockedVersion(t *testing.T) {
	d := openDatabase(t, deps.Postgres)
	ctx := t.Context()
	tenant := idgen.New()
	const shard = 1
	specs := make([]biz.Spec, 0, 3)
	for i := range 1024 {
		key := biz.Key{Kind: "k", Name: strconv.Itoa(i)}
		if key.Shard("svc", tenant) == shard {
			specs = append(specs, biz.Spec{
				TenantID: tenant, Key: key, FireAt: d.clk.Now().Add(time.Duration(i-1024) * time.Second),
			})
			if len(specs) == 3 {
				break
			}
		}
	}
	require.Len(t, specs, 3)
	results, err := d.registrar(10).Schedule(ctx, "svc", specs)
	require.NoError(t, err)
	var start time.Time
	require.NoError(t, d.admin.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&start))
	for _, commit := range []bool{false, true} {
		// 登记者改动第二个到期项。首轮回滚，次轮提交；第三个到期项始终位于下一页。
		page := readAcrossReplacement(t, d, specs[1], commit)
		require.False(t, page.Cutoff.Before(start))
		require.Equal(t, d.clk.Now(), page.LocalCutoff)
		require.Equal(t, 2, page.Candidates)
		require.Equal(t, specs[1].FireAt, page.Last.FireAt)
		if commit {
			require.Len(t, page.Rows, 1)
		} else {
			require.Len(t, page.Rows, 2)
			require.Equal(t, results[1].FireID, page.Rows[1].FireID)
		}
		require.Equal(t, results[0].FireID, page.Rows[0].FireID)
		next, err := d.due.ListDue(ctx, shard, page.Cutoff, page.Last, 2)
		require.NoError(t, err)
		require.Equal(t, page.Cutoff, next.Cutoff)
		require.Zero(t, next.LocalCutoff)
		require.Len(t, next.Rows, 1)
		require.Equal(t, results[2].FireID, next.Rows[0].FireID)
	}
}

func readAcrossReplacement(t *testing.T, d *pgFixture, spec biz.Spec, commit bool) biz.DuePage {
	t.Helper()
	var page biz.DuePage
	var readErr error
	var readers sync.WaitGroup
	defer readers.Wait()
	abort := errors.New("回滚同版本替换")
	ctx := t.Context()
	err := d.store.InTx(ctx, spec.TenantID, func(txCtx context.Context) error {
		rows, err := d.store.Lock(txCtx, spec.TenantID, "svc", []biz.Key{spec.Key})
		require.NoError(t, err)
		require.Len(t, rows, 1)
		rows[0].FireID, rows[0].Payload = idgen.New(), []byte("new")
		require.NoError(t, d.store.Update(txCtx, rows))
		var pid int
		require.NoError(t, d.app.Conn(txCtx).Raw("SELECT pg_backend_pid()").Row().Scan(&pid))
		readers.Go(func() {
			page, readErr = d.due.ListDue(ctx, spec.Key.Shard("svc", spec.TenantID), time.Time{}, biz.Cursor{}, 2)
		})
		// 等待扫描在数据库中排队，再提交或回滚，排除扫描还没看到旧版本的情况。
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			var blocked bool
			err := d.admin.QueryRow(ctx, `SELECT EXISTS (
				SELECT 1 FROM pg_stat_activity WHERE datname=current_database() AND $1=ANY(pg_blocking_pids(pid))
			)`, pid).Scan(&blocked)
			require.NoError(c, err)
			require.True(c, blocked)
		}, 5*time.Second, 5*time.Millisecond)
		if !commit {
			return abort
		}
		return nil
	})
	if commit {
		require.NoError(t, err)
	} else {
		require.ErrorIs(t, err, abort)
	}
	readers.Wait()
	require.NoError(t, readErr)
	return page
}
