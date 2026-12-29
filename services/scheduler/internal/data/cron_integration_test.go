//go:build integration

package data

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/cronexpr"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/scheduler/internal/biz"
)

type cronFixture struct {
	*pgFixture
	auditor  *Auditor
	calendar *biz.Calendar
	pm       *db.Partman
}

func newCronFixture(t *testing.T) *cronFixture {
	t.Helper()
	d := openDatabase(t, deps.Postgres)
	pm := d.partman()
	reports, err := pm.Maintain(t.Context())
	require.NoError(t, err)
	require.Len(t, reports, 1)
	require.EqualValues(t, 3, reports[0].FuturePartitions)
	writer := outbox.NewWriter(outbox.WriterOptions{Service: "scheduler", Clock: d.clk})
	recorder, err := audit.NewRecorder("scheduler", writer, audit.WithClock(d.clk))
	require.NoError(t, err)
	f := &cronFixture{pgFixture: d, auditor: &Auditor{App: d.app, Clock: d.clk, Recorder: recorder}, pm: pm}
	f.calendar = f.control(t, true, 1000, 1000000)
	return f
}

func (d *cronFixture) control(t *testing.T, enabled bool, quota, total int64) *biz.Calendar {
	t.Helper()
	return biz.NewCalendar(d.registrar(total), d.cronOptions(t, enabled, quota))
}

func (d *cronFixture) cronOptions(t *testing.T, enabled bool, quota int64) biz.CronOptions {
	t.Helper()
	catalog, err := cronexpr.DefaultCatalog()
	require.NoError(t, err)
	codec, err := pagination.NewCodec(bytes.Repeat([]byte{0xa4}, 32))
	require.NoError(t, err)
	return biz.CronOptions{
		Repo: d.store, Catalog: catalog, Pagination: codec, Audit: d.auditor, Enabled: enabled, Quota: quota,
	}
}

func (d *cronFixture) change() biz.CronChange {
	return biz.CronChange{
		CronKey: biz.CronKey{TenantID: idgen.New(), Owner: "rule", Name: idgen.NewString()}, RequestID: uuid.New(),
		Definition: biz.Definition{
			Expression: "* * * * *", TimeZone: "UTC", Policy: biz.Latest, Revision: 1, Payload: []byte{0, 1, 0xff, 0},
			StartAt: new(d.clk.Now().Truncate(time.Minute)), TraceParent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		},
	}
}

func (d *cronFixture) apply(t *testing.T, c biz.CronChange, outcome biz.Outcome) biz.CronResult {
	t.Helper()
	res, err := d.calendar.Change(t.Context(), c)
	require.NoError(t, err)
	require.Equal(t, outcome, res.Outcome)
	return res
}

func TestCronPostgres(t *testing.T) {
	for _, tc := range []struct {
		name string
		run  func(*testing.T, *cronFixture)
	}{
		{"idempotency", checkCronRequests},
		{"roles", checkCronRoles},
		{"cursor", checkCursorBatch},
		{"limits", checkCronLimits},
		{"timer", checkTimerProof},
	} {
		t.Run(tc.name, func(t *testing.T) { tc.run(t, newCronFixture(t)) })
	}
}

func TestHistoryCrossesUTCDate(t *testing.T) {
	for _, bound := range []time.Time{
		time.Date(2024, 4, 6, 0, 0, 0, 0, time.UTC),
		time.Date(2024, 5, 1, 0, 0, 0, 0, time.UTC),
	} {
		t.Run(bound.Format(time.DateOnly), func(t *testing.T) {
			checkHistoryBoundary(t, newCronFixture(t), bound)
		})
	}
}

func checkHistoryBoundary(t *testing.T, d *cronFixture, bound time.Time) {
	t.Helper()
	ctx := t.Context()
	d.clk.Advance(bound.Add(-100 * time.Millisecond).Sub(d.clk.Now()))
	// 读副本取好日界后，写副本在次日提交新的第 3 条终态。两个时钟均在允许偏差内。
	copyPG := *d.pgFixture
	copyPG.clk = clock.NewFake(d.clk.Now())
	reader := (&cronFixture{pgFixture: &copyPG}).control(t, true, 1000, 1000000)
	c := d.change()
	c.StartAt = new(bound.Add(-3 * time.Minute))
	d.apply(t, c, biz.Created)
	for i := 2; i <= 3; i++ {
		c.Revision, c.RequestID, c.StartAt = int64(i), uuid.New(), new(c.StartAt.Add(time.Minute))
		d.apply(t, c, biz.Replaced)
	}
	q := biz.CronQuery{CronKey: c.CronKey, PageSize: 1}
	first, err := reader.History(ctx, q)
	require.NoError(t, err)
	require.EqualValues(t, 2, first.ThroughSeq)
	require.NotEmpty(t, first.NextToken)
	d.clk.Advance(200 * time.Millisecond)
	c.RequestID, c.Disable = uuid.New(), true
	d.apply(t, c, biz.DisableSucceeded)
	for _, after := range []int64{2, 0} {
		// 即使当前页的两行均可见，也不能签发漏掉尾行的固定窗口。
		stale := q
		stale.AfterSeq = after
		page, err := reader.History(ctx, stale)
		require.True(t, errorx.IsReason(err, errorx.ReasonUnavailable), "after=%d err=%v page=%+v", after, err, page)
		require.Empty(t, page)
	}
	q.PageToken = first.NextToken
	page, err := reader.History(ctx, q)
	require.NoError(t, err)
	require.EqualValues(t, 2, page.ThroughSeq)
	require.Empty(t, page.NextToken)
	require.Empty(t, page.Missing)
	require.Len(t, page.Rows, 1)
	require.EqualValues(t, 2, page.Rows[0].Seq)
	copyPG.clk.Advance(200 * time.Millisecond)
	q.PageToken, q.AfterSeq = "", 2
	page, err = reader.History(ctx, q)
	require.NoError(t, err)
	require.Empty(t, page.Missing)
	require.Len(t, page.Rows, 1)
	require.EqualValues(t, 3, page.Rows[0].Seq)
	_, err = d.admin.Exec(ctx, "DELETE FROM cron_occurrence WHERE tenant_id=$1 AND seq=2", c.TenantID)
	require.NoError(t, err)
	q.AfterSeq = 1
	page, err = reader.History(ctx, q)
	require.NoError(t, err)
	require.Equal(t, []biz.Missing{{Start: 2, End: 2}}, page.Missing)
	copyPG.clk.Advance(31 * 24 * time.Hour)
	page, err = reader.History(ctx, q)
	require.NoError(t, err)
	require.Equal(t, []biz.Missing{{Start: 2, End: 3}}, page.Missing)
}

func checkCronRequests(t *testing.T, d *cronFixture) {
	ctx := t.Context()
	c := d.change()
	first := d.apply(t, c, biz.Created)
	require.Equal(t, c.StartAt, first.NextAt)
	disabled := biz.CronChange{CronKey: c.CronKey, Disable: true, Definition: biz.Definition{Revision: 2}, RequestID: uuid.New()}
	d.apply(t, disabled, biz.DisableSucceeded)
	c.TraceParent = ""
	require.Equal(t, first, d.apply(t, c, biz.Created))
	for _, other := range []string{"rule", "data"} {
		mismatch := c
		mismatch.Owner, mismatch.Payload = other, nil
		_, err := d.calendar.Change(ctx, mismatch)
		require.True(t, errorx.IsReason(err, errorx.ReasonInvalidArgument), "%+v", err)
		require.Contains(t, errorx.From(err).Metadata(), "field.request_id")
	}
	var audits int
	require.NoError(t, d.admin.QueryRow(ctx, `SELECT count(id) FROM mq_outbox WHERE subject LIKE 'audit.scheduler.cron.%'`).Scan(&audits))
	require.Equal(t, 2, audits)
	plan, err := d.calendar.GetCron(ctx, c.CronKey)
	require.NoError(t, err)
	require.Equal(t, biz.Disabled, plan.State)
	require.EqualValues(t, 1, plan.SettledSeq)
	page, err := d.calendar.History(ctx, biz.CronQuery{CronKey: c.CronKey})
	require.NoError(t, err)
	require.Len(t, page.Rows, 1)
	require.Equal(t, biz.GapDisabled, page.Rows[0].Reason)
	require.Equal(t, d.clk.Now().Add(time.Microsecond), page.Rows[0].To)
	d.clk.Advance(biz.Retention)
	expired, err := d.due.ExpiredRequests(ctx, c.Shard(), d.clk.Now(), 500)
	require.NoError(t, err)
	require.Len(t, expired, 2)
	res := d.apply(t, c, biz.Superseded)
	require.False(t, res.Active)
	require.EqualValues(t, 2, res.Revision)
	ids := []uuid.UUID{expired[0].ID, expired[1].ID}
	require.NoError(t, d.store.InTx(ctx, c.TenantID, func(ctx context.Context) error {
		count, err := d.store.PurgeRequests(ctx, c.TenantID, ids, d.clk.Now())
		require.EqualValues(t, 1, count)
		return err
	}))
	require.Equal(t, res, d.apply(t, c, biz.Superseded))
}

func checkCronRoles(t *testing.T, d *cronFixture) {
	ctx := t.Context()
	c := d.change()
	d.apply(t, c, biz.Created)
	for _, q := range []string{
		"SELECT payload FROM cron_schedule", "SELECT owner FROM cron_schedule",
		"SELECT pending_payload FROM cron_cursor", "SELECT pending_id FROM cron_cursor",
		"SELECT reason FROM cron_occurrence", "SELECT held FROM cron_capacity",
		"SELECT response FROM cron_request", "SELECT digest FROM cron_request",
		"SELECT id FROM cron_inspection_progress", "DELETE FROM cron_request", "UPDATE cron_schedule SET revision=2",
	} {
		err := d.platform.InTx(db.AsPlatform(ctx), func(ctx context.Context) error { return d.platform.Conn(ctx).Exec(q).Error })
		require.Equal(t, db.SQLStateInsufficientPriv, db.SQLState(err), q)
	}
	require.NoError(t, d.store.InTx(ctx, idgen.New(), func(ctx context.Context) error {
		for _, table := range []string{"cron_schedule", "cron_cursor", "cron_occurrence", "cron_capacity", "cron_request", "cron_inspection_progress"} {
			var n int64
			require.NoError(t, d.app.Conn(ctx).Table(table).Count(&n).Error)
			require.Zero(t, n, table)
		}
		_, err := d.store.ReadCron(ctx, c.CronKey)
		require.ErrorIs(t, err, db.ErrTenantMismatch)
		_, err = d.store.Progress(ctx, c.TenantID, c.Shard())
		require.ErrorIs(t, err, db.ErrTenantMismatch)
		return nil
	}))
	_, err := d.store.LockCron(ctx, c.CronKey)
	require.ErrorIs(t, err, db.ErrTenantMismatch)
	for _, q := range []string{"DELETE FROM cron_occurrence", "UPDATE cron_occurrence SET seq=2", "DELETE FROM cron_occurrence_p202404"} {
		err := d.store.InTx(ctx, c.TenantID, func(ctx context.Context) error { return d.app.Conn(ctx).Exec(q).Error })
		require.Equal(t, db.SQLStateInsufficientPriv, db.SQLState(err), q)
	}
	var missing int
	require.NoError(t, d.admin.QueryRow(ctx, `SELECT count(c.oid) FROM pg_class c JOIN pg_attribute a ON a.attrelid=c.oid
		WHERE c.relname LIKE 'cron_%' AND c.relkind IN ('r','p') AND NOT c.relispartition AND a.attnum>0
		AND (NOT c.relrowsecurity OR NOT c.relforcerowsecurity OR obj_description(c.oid) IS NULL OR
		 col_description(c.oid,a.attnum) IS NULL)`).Scan(&missing))
	require.Zero(t, missing)
}

func checkCursorBatch(t *testing.T, d *cronFixture) {
	ctx := t.Context()
	c := d.change()
	d.apply(t, c, biz.Created)
	alt := c
	alt.Name, alt.RequestID, alt.Payload = idgen.NewString(), uuid.New(), nil
	d.apply(t, alt, biz.Created)
	a, err := d.calendar.GetCron(ctx, c.CronKey)
	require.NoError(t, err)
	b, err := d.calendar.GetCron(ctx, alt.CronKey)
	require.NoError(t, err)
	require.Empty(t, a.Payload)
	require.Empty(t, a.TraceParent)
	ids := []uuid.UUID{a.ID, b.ID}
	require.NoError(t, d.store.InTx(ctx, c.TenantID, func(ctx context.Context) error {
		preview, err := d.store.ReadCandidates(ctx, c.TenantID, ids)
		require.NoError(t, err)
		require.Len(t, preview, 2)
		plans, sampled, err := d.store.LockCandidates(ctx, c.TenantID, ids)
		require.NoError(t, err)
		require.Len(t, plans, 2)
		require.WithinDuration(t, time.Now(), sampled, time.Second)
		writes := make([]*biz.CronWrite, 0, len(plans))
		for _, p := range plans {
			p.LastSeq = 1
			p.Pending = &biz.Snapshot{
				ID: idgen.New(), Seq: 1, Revision: 1, FireAt: *p.NextAt, DecidedAt: d.clk.Now(), RetryAt: d.clk.Now(),
				ScheduledAt: p.ScheduledAt, Payload: p.Payload, TraceParent: p.TraceParent, TZDBVersion: p.TZDBVersion,
			}
			p.NextAt = new(p.NextAt.Add(time.Minute))
			writes = append(writes, &biz.CronWrite{Plan: p, Actor: "scheduler", At: d.clk.Now()})
		}
		return d.store.SaveCron(ctx, writes, 1000)
	}))
	rows, err := d.due.Candidates(ctx, c.Shard(), d.clk.Now(), biz.Cursor{}, 1)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	_, err = d.due.Candidates(ctx, c.Shard(), d.clk.Now(), biz.Cursor{ID: rows[0].ID, FireAt: rows[0].WakeAt}, 100)
	require.NoError(t, err)
	sample, err := d.due.Sample(ctx, c.Shard(), d.clk.Now())
	require.NoError(t, err)
	require.Positive(t, sample.Pending)
	require.EqualValues(t, 3, sample.FuturePartitions)
	checkRetainedSnapshot(t, d, c)
}

func checkRetainedSnapshot(t *testing.T, d *cronFixture, c biz.CronChange) {
	ctx := t.Context()
	d.clk.Advance(27 * 24 * time.Hour)
	next := c
	next.RequestID, next.Revision, next.Payload, next.StartAt = uuid.New(), 2, nil, new(d.clk.Now())
	d.apply(t, next, biz.Replaced)
	page, err := d.calendar.History(ctx, biz.CronQuery{CronKey: c.CronKey})
	require.NoError(t, err)
	require.Zero(t, page.ThroughSeq)
	require.Empty(t, page.Rows)
	require.NoError(t, d.store.InTx(ctx, c.TenantID, func(ctx context.Context) error {
		p, err := d.store.LockCron(ctx, c.CronKey)
		require.NoError(t, err)
		require.Equal(t, c.Payload, p.Pending.Payload)
		require.Equal(t, c.TraceParent, p.Pending.TraceParent)
		require.EqualValues(t, 1, p.Pending.Revision)
		require.EqualValues(t, 2, p.LastSeq)
		record := &biz.Occurrence{
			ID: p.Pending.ID, Seq: 1, Revision: 1, FireAt: p.Pending.FireAt, ScheduledAt: p.Pending.ScheduledAt,
			DecidedAt: p.Pending.DecidedAt, PublishedAt: d.clk.Now(), TZDBVersion: p.Pending.TZDBVersion,
		}
		p.Pending, p.SettledSeq = nil, p.LastSeq
		return d.store.SaveCron(ctx, []*biz.CronWrite{{Plan: p, Actor: "scheduler", At: d.clk.Now(), Record: record}}, 1000)
	}))
	q := biz.CronQuery{CronKey: c.CronKey, PageSize: 1}
	page, err = d.calendar.History(ctx, q)
	require.NoError(t, err)
	require.EqualValues(t, 2, page.ThroughSeq)
	require.Len(t, page.Rows, 1)
	require.Equal(t, *c.StartAt, page.Rows[0].FireAt)
	require.Equal(t, d.clk.Now(), page.Rows[0].PublishedAt)
	require.NotEmpty(t, page.NextToken)
	q.PageToken = page.NextToken
	page, err = d.calendar.History(ctx, q)
	require.NoError(t, err)
	require.Equal(t, biz.GapReplaced, page.Rows[0].Reason)
	require.Empty(t, page.NextToken)
	d.clk.Advance(31 * 24 * time.Hour)
	_, err = d.calendar.History(ctx, q)
	require.Error(t, err)
	q.PageToken = ""
	page, err = d.calendar.History(ctx, q)
	require.NoError(t, err)
	require.Equal(t, []biz.Missing{{Start: 1, End: 2}}, page.Missing)
}

func checkCronLimits(t *testing.T, d *cronFixture) {
	ctx := t.Context()
	c := d.change()
	off := d.control(t, false, 1, 10)
	_, err := off.Change(ctx, c)
	require.True(t, errorx.IsReason(err, errorx.ReasonPreconditionFailed))
	reg := d.control(t, true, 1, 10)
	var group errgroup.Group
	decided := make(chan biz.CronChange, 3)
	for range 3 {
		other := c
		other.Name, other.RequestID = idgen.NewString(), uuid.New()
		group.Go(func() error {
			_, err := reg.Change(ctx, other)
			if err == nil {
				decided <- other
				return nil
			}
			if !errorx.IsReason(err, errorx.ReasonQuotaExceeded) {
				return fmt.Errorf("unexpected quota result: %w", err)
			}
			return nil
		})
	}
	require.NoError(t, group.Wait())
	require.Len(t, decided, 1)
	won := <-decided
	_, err = off.Change(ctx, won)
	require.NoError(t, err)
	_, err = d.control(t, true, 10, 1).Change(ctx, c)
	require.True(t, errorx.IsReason(err, errorx.ReasonQuotaExceeded))
	won.Disable, won.RequestID = true, uuid.New()
	_, err = off.Change(ctx, won)
	require.NoError(t, err)
	_, err = reg.Change(ctx, c)
	require.NoError(t, err)
	checkRequestLock(t, d, c)
}

func checkRequestLock(t *testing.T, d *cronFixture, c biz.CronChange) {
	ctx := t.Context()
	tx, err := d.admin.Begin(ctx)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, "SELECT id FROM cron_request WHERE tenant_id=$1 AND request_id=$2 FOR UPDATE", c.TenantID, c.RequestID)
	require.NoError(t, err)
	_, err = d.calendar.Change(ctx, c)
	require.True(t, errorx.IsReason(err, errorx.ReasonConflict))
	require.NoError(t, tx.Rollback(ctx))
}

func checkTimerProof(t *testing.T, d *cronFixture) {
	ctx := t.Context()
	c := d.change()
	k := biz.TimerKey{Owner: "rule", TenantID: c.TenantID, Key: biz.Key{Kind: "wait", Name: c.Name}}
	spec := biz.Spec{TenantID: c.TenantID, Key: k.Key, Version: 3, FireAt: d.clk.Now(), Payload: c.Payload}
	got, err := d.calendar.Schedule(ctx, "rule", []biz.Spec{spec})
	require.NoError(t, err)
	p, err := d.calendar.GetTimer(ctx, k)
	require.NoError(t, err)
	require.Equal(t, biz.Pending, p.State)
	digest := sha256.Sum256(c.Payload)
	require.Equal(t, digest[:], p.PayloadDigest)
	page, err := d.due.ListDue(ctx, spec.Key.Shard("rule", c.TenantID), time.Time{}, biz.Cursor{}, 10)
	require.NoError(t, err)
	rows := page.Rows
	require.Len(t, rows, 1)
	_, err = d.due.MarkFired(ctx, []biz.FiredRef{{ID: rows[0].ID, FireID: p.FireID}}, d.clk.Now())
	require.NoError(t, err)
	p, err = d.calendar.GetTimer(ctx, k)
	require.NoError(t, err)
	require.Equal(t, biz.Fired, p.State)
	require.Equal(t, got[0].FireID, p.FireID)
	_, err = d.admin.Exec(ctx, "UPDATE timer SET updated_by='system:rule',version=4 WHERE tenant_id=$1", c.TenantID)
	require.NoError(t, err)
	_, err = d.calendar.GetTimer(ctx, k)
	require.True(t, errorx.IsReason(err, errorx.ReasonPreconditionFailed))
	_, err = d.calendar.Cancel(ctx, "rule", []biz.Ref{{TenantID: c.TenantID, Key: k.Key, MaxVersion: new(int64(5))}})
	require.NoError(t, err)
	p, err = d.calendar.GetTimer(ctx, k)
	require.NoError(t, err)
	require.Equal(t, biz.Canceled, p.State)
	require.Nil(t, p.PayloadDigest)
	require.Nil(t, p.FireAt)
	d.clk.Advance(biz.Retention)
	_, err = d.calendar.GetTimer(ctx, k)
	require.True(t, errorx.IsReason(err, errorx.ReasonNotFound))
}
