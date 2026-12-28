//go:build integration

package data

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/scheduler/internal/biz"
)

func TestPartitionRecovery(t *testing.T) {
	ctx := t.Context()
	f := newCronFixture(t)
	request := f.change()
	f.apply(t, request, biz.Created)
	f.clk.Advance(27 * 24 * time.Hour)
	_, err := f.admin.Exec(ctx, "DROP TABLE cron_occurrence_p202405")
	require.NoError(t, err)
	request.RequestID, request.Disable = uuid.New(), true
	_, err = f.calendar.Change(ctx, request)
	require.True(t, errorx.IsReason(err, errorx.ReasonUnavailable), "expected failed write: %v", err)
	unmodified, err := f.calendar.GetCron(ctx, request.CronKey)
	require.NoError(t, err)
	require.Equal(t, biz.Active, unmodified.State)
	require.Zero(t, unmodified.SettledSeq)
	for _, q := range []string{
		"SELECT count(id) FROM mq_outbox WHERE subject='audit.scheduler.cron.disabled'",
		"SELECT count(id) FROM cron_request WHERE method='DisableCron'",
	} {
		var count int
		require.NoError(t, f.admin.QueryRow(ctx, q).Scan(&count))
		require.Zero(t, count)
	}
	_, err = f.pm.Maintain(ctx)
	require.NoError(t, err)
	f.apply(t, request, biz.DisableSucceeded)
	p, err := f.calendar.History(ctx, biz.CronQuery{CronKey: request.CronKey})
	require.NoError(t, err)
	require.Len(t, p.Rows, 1)
	require.Equal(t, biz.GapDisabled, p.Rows[0].Reason)
	f.clk.Advance(65 * 24 * time.Hour)
	reports, err := f.pm.Maintain(ctx)
	require.NoError(t, err)
	require.Contains(t, reports[0].Dropped, "cron_occurrence_p202405")
	p, err = f.calendar.History(ctx, biz.CronQuery{CronKey: request.CronKey})
	require.NoError(t, err)
	require.Equal(t, []biz.Missing{{Start: 1, End: 1}}, p.Missing)
}

func TestCronInspection(t *testing.T) {
	f := newCronFixture(t)
	ctx := t.Context()
	metrics, err := NewMetrics(nil, f.clk)
	require.NoError(t, err)
	pool := LeasePool{App: f.app, Clock: f.clk, Monitor: metrics}
	require.ErrorIs(t, pool.checkClock(ctx), biz.ErrClockSkew)
	req := f.change()
	f.apply(t, req, biz.Created)
	f.clk.Advance(time.Hour)
	req.RequestID, req.Revision, req.StartAt = uuid.New(), 2, new(f.clk.Now())
	f.apply(t, req, biz.Replaced)
	from := f.clk.Now().Add(-time.Hour)
	until := f.clk.Now().Add(time.Second)
	shard := req.Shard()
	for table := biz.CheckSchedules; table <= biz.CheckCapacity; table++ {
		page := biz.InspectionPage{Table: table, Shard: shard, From: from, Until: until, Limit: 20}
		rows, err := f.due.Enumerate(ctx, page)
		require.NoError(t, err)
		require.NotEmpty(t, rows)
		require.NoError(t, f.store.InTx(ctx, req.TenantID, func(ctx context.Context) error {
			n, err := f.store.Invalid(ctx, req.TenantID, page, rows)
			require.Zero(t, n, "table=%v", table)
			return err
		}))
		page.After = rows[len(rows)-1]
		end, err := f.due.Enumerate(ctx, page)
		require.NoError(t, err)
		require.Empty(t, end)
	}
	checkOrphans(t, f, req)
	platform := uuid.MustParse(audit.PlatformTenantID)
	report := biz.InspectionReport{From: from, Until: until, Checked: 5, Shard: shard, Revision: 2, Orphans: 2}
	require.NoError(t, f.store.InTx(ctx, platform, func(ctx context.Context) error {
		advanced, err := f.store.Advance(ctx, platform, report)
		require.NoError(t, err)
		require.True(t, advanced)
		return f.auditor.Inspection(ctx, report)
	}))
	require.NoError(t, f.store.InTx(ctx, platform, func(ctx context.Context) error {
		progress, err := f.store.Progress(ctx, platform, shard)
		require.NoError(t, err)
		require.EqualValues(t, 2, progress.Orphans)
		require.True(t, progress.CheckedUntil.IsZero())
		advanced, err := f.store.Advance(ctx, platform, report)
		require.NoError(t, err)
		require.False(t, advanced)
		report.Previous = progress
		report.Orphans, report.Revision, report.Incomplete = 0, 3, true
		advanced, err = f.store.Advance(ctx, platform, report)
		require.NoError(t, err)
		require.True(t, advanced)
		progress, err = f.store.Progress(ctx, platform, shard)
		require.NoError(t, err)
		require.EqualValues(t, 2, progress.Orphans)
		return nil
	}))
}

func checkOrphans(t *testing.T, f *cronFixture, req biz.CronChange) {
	t.Helper()
	ctx := t.Context()
	_, err := f.admin.Exec(ctx, `UPDATE cron_capacity SET held=0 WHERE tenant_id=$1`, req.TenantID)
	require.NoError(t, err)
	_, err = f.admin.Exec(ctx, `DELETE FROM cron_schedule WHERE tenant_id=$1`, req.TenantID)
	require.NoError(t, err)
	_, err = f.admin.Exec(ctx, `UPDATE cron_capacity SET held=1 WHERE tenant_id=$1`, req.TenantID)
	require.NoError(t, err)
	for _, table := range []biz.InspectionTable{biz.CheckCursors, biz.CheckOccurrences, biz.CheckCapacity} {
		page := biz.InspectionPage{
			Table: table, Shard: req.Shard(), From: f.clk.Now().Add(-time.Hour), Until: f.clk.Now().Add(time.Second), Limit: 20,
		}
		rows, err := f.due.Enumerate(ctx, page)
		require.NoError(t, err)
		require.NoError(t, f.store.InTx(ctx, req.TenantID, func(ctx context.Context) error {
			n, err := f.store.Invalid(ctx, req.TenantID, page, rows)
			require.EqualValues(t, 1, n, "table=%v", table)
			return err
		}))
		next, err := f.due.Enumerate(ctx, page)
		require.NoError(t, err)
		require.Equal(t, rows, next)
	}
}

func TestCronQueryPlans(t *testing.T) {
	f := newCronFixture(t)
	ctx := t.Context()
	req := f.change()
	f.apply(t, req, biz.Created)
	plan, err := f.calendar.GetCron(ctx, req.CronKey)
	require.NoError(t, err)
	// 构造单一热点租户、跨租户候选和有足够记录的实际月分区，检查沿索引定位与裁剪。
	for _, stmt := range []struct {
		sql  string
		args []any
	}{
		{`INSERT INTO cron_schedule
		(id,tenant_id,owner,origin,timer_key,shard,revision,state,start_at,scheduled_at,expression,
		  time_zone,tzdb_version,misfire_policy,payload,created_by,updated_by)
		SELECT gen_random_uuid(),CASE WHEN n%2=0 THEN $1::uuid ELSE gen_random_uuid() END,
		  'rule','business','00000000-0000-7000-8000-'||lpad(n::text,12,'0'),n%16,1,
		  'active',now(),now(),'* * * * *','UTC','UTC','latest','','system:rule','system:rule'
		FROM generate_series(1,10000) n`, []any{req.TenantID}},
		{`INSERT INTO cron_cursor
		(id,tenant_id,schedule_id,shard,last_seq,settled_seq,next_at,wake_at,attempts,created_by,updated_by)
		SELECT gen_random_uuid(),s.tenant_id,s.id,s.shard,0,0,s.start_at,s.start_at,0,'system:rule','system:rule'
		FROM cron_schedule s WHERE s.timer_key LIKE '00000000-%'`, nil},
		{`INSERT INTO cron_occurrence
		(id,tenant_id,schedule_id,shard,seq,cron_revision,kind,tzdb_version,decided_at,fire_at,scheduled_at,
		  published_at,utc_offset_seconds,created_by,updated_by,created_at)
		SELECT gen_random_uuid(),$1,$2,$3,n,1,'published','UTC',$4,$4,$4,$4,0,'scheduler','scheduler',$4
		FROM generate_series(1,10000) n`, []any{req.TenantID, plan.ID, req.Shard(), f.clk.Now()}},
		{`UPDATE cron_cursor SET settled_seq=10000,last_seq=10000 WHERE tenant_id=$1 AND schedule_id=$2`, []any{req.TenantID, plan.ID}},
		{"ANALYZE cron_schedule", nil},
		{"ANALYZE cron_cursor", nil},
		{"ANALYZE cron_occurrence", nil},
	} {
		_, err = f.admin.Exec(ctx, stmt.sql, stmt.args...)
		require.NoError(t, err)
	}
	checkCronAppPlan(t, f, plan)
	require.NoError(t, f.due.scanInOrder(ctx, func(tx *gorm.DB) error {
		var lines []string
		err := tx.Raw("EXPLAIN (ANALYZE, BUFFERS) "+candidatesSQL+candidateCursorSQL+candidateOrder,
			req.Shard(), f.clk.Now().AddDate(10, 0, 0), f.clk.Now(), idgen.New(), 100).Scan(&lines).Error
		require.NoError(t, err)
		explain := strings.Join(lines, "\n")
		require.Contains(t, explain, "idx_cron_cursor_shard_wake_at_id")
		require.NotContains(t, explain, "Sort")
		t.Logf("cron_cursor candidate RLS plan\n%s", explain)
		return nil
	}))
}

func checkCronAppPlan(t *testing.T, f *cronFixture, p *biz.CronSchedule) {
	t.Helper()
	require.NoError(t, f.store.InTx(t.Context(), p.TenantID, func(ctx context.Context) error {
		key := []any{p.TenantID, p.Owner, "business", p.Name}
		now := f.clk.Now()
		first := biz.CronRange{CronKey: p.CronKey, From: now.Add(-biz.HistoryRetention), To: now.Add(time.Hour), AfterSeq: 100, Limit: 21}
		next := first
		next.ThroughSeq = new(int64(9999))
		for _, q := range []struct {
			stmt string
			args []any
		}{
			{readCronSQL, key},
			{lockCronSQL, key},
			{lockCandidatesSQL, []any{p.TenantID, db.Array([]uuid.UUID{p.ID, idgen.New()})}},
			{historySQL, historyArgs(first)},
			{historySQL, historyArgs(next)},
		} {
			var lines []string
			err := f.app.Conn(ctx).Raw("EXPLAIN (ANALYZE, BUFFERS) "+q.stmt, q.args...).Scan(&lines).Error
			require.NoError(t, err)
			plan := strings.Join(lines, "\n")
			require.Contains(t, plan, "Index", plan)
			require.Contains(t, plan, "Buffers:", plan)
			if q.stmt == historySQL && q.args[0] == (*int64)(nil) {
				// 首页核验是否有跨日落库的终态。优化器可以顺序访问尚无任何行的未来分区。
				for line := range strings.SplitSeq(plan, "\n") {
					if strings.Contains(line, "Seq Scan on cron_") {
						require.Regexp(t, `Seq Scan on cron_occurrence_p20240[567] .+actual .+ rows=0 `, line)
					}
				}
			} else {
				require.NotContains(t, plan, "Seq Scan on cron_", plan)
				require.NotContains(t, plan, "cron_occurrence_p202405")
			}
			t.Logf("application tenant RLS plan\n%s", plan)
		}
		return nil
	}))
}
