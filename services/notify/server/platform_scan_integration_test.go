//go:build integration

package server

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
)

func (f *flow) scanRecords(ctx context.Context) ([]*eventv1.AuditRecord, error) {
	var rows []struct{ Payload []byte }
	err := f.store.Tx(ctx, uuid.MustParse(audit.PlatformTenantID), func(ctx context.Context) error {
		return f.business.Conn(ctx).Raw(`SELECT payload FROM mq_outbox
 WHERE tenant_id=? AND subject LIKE 'audit.notify.scan.%' ORDER BY created_at,id`,
			audit.PlatformTenantID).Scan(&rows).Error
	})
	if err != nil {
		return nil, err
	}
	records := make([]*eventv1.AuditRecord, 0, len(rows))
	for _, row := range rows {
		v := new(eventv1.AuditRecord)
		if err := proto.Unmarshal(row.Payload, v); err != nil {
			return nil, err
		}
		records = append(records, v)
	}
	return records, nil
}

func (f *flow) platformScans(t *testing.T) []*eventv1.AuditRecord {
	t.Helper()
	records, err := f.scanRecords(t.Context())
	requireOK(t, err)
	for _, rec := range records {
		require.Equal(t, audit.PlatformTenantID, rec.GetTenantId())
		require.Equal(t, "notify", rec.GetSource())
		require.Equal(t, "notify", rec.GetActor().GetId())
		require.NotEmpty(t, rec.GetResourceName())
		require.NotNil(t, rec.GetOccurTime())
		require.NotNil(t, rec.GetNewValue())
		require.NotContains(t, rec.String(), f.tenant.String())
		v := rec.GetNewValue().GetFields()
		require.Equal(t, rec.GetAction(), v["scope"].GetStringValue())
		require.Equal(t, "scans/"+v["round_id"].GetStringValue(), rec.GetResourceName())
		require.NotEmpty(t, v["instance"].GetStringValue())
		require.NotEmpty(t, v["started_at"].GetStringValue())
	}
	return records
}

// scanClock 逐次放行轮询唤醒，推进虚拟时间时合并中间节拍。再次调用 C 说明上一轮已返回。
type scanClock struct {
	clock.Clock
	clock.Ticker
	tick  chan time.Time
	ready chan struct{}
}

func (c *scanClock) NewTicker(step time.Duration) clock.Ticker {
	c.Ticker = c.Clock.NewTicker(step)
	return c
}

func (c *scanClock) C() <-chan time.Time {
	c.ready <- struct{}{}
	return c.tick
}

func runScanCycles(t *testing.T, f *flow, d *delivery, clk *scanClock) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	var workers errgroup.Group
	workers.Go(func() error { return d.Worker.Run(ctx) })
	defer func() {
		cancel()
		requireOK(t, workers.Wait())
	}()
	for _, step := range []struct {
		elapsed time.Duration
		records int
	}{
		{0, 4},
		{100 * time.Millisecond, 4},
		{400 * time.Millisecond, 4},
		{14500 * time.Millisecond, 10},
	} {
		if step.elapsed != 0 {
			f.clock.Advance(step.elapsed)
			clk.tick <- clk.Now()
		}
		select {
		case <-clk.ready:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		require.Len(t, f.platformScans(t), step.records)
	}
}

func scanEnds(t *testing.T, rows []*eventv1.AuditRecord) map[string][]*eventv1.AuditRecord {
	t.Helper()
	starts := map[string]string{}
	ends := map[string][]*eventv1.AuditRecord{}
	out := map[string][]*eventv1.AuditRecord{}
	for _, rec := range rows {
		id := rec.GetResourceName()
		v := rec.GetNewValue().GetFields()
		if v["state"].GetStringValue() == "STARTED" {
			require.NotContains(t, starts, id)
			starts[id] = rec.GetAction()
			continue
		}
		require.NotEmpty(t, v["finished_at"].GetStringValue())
		ends[id] = append(ends[id], rec)
		out[rec.GetAction()] = append(out[rec.GetAction()], rec)
	}
	require.Len(t, ends, len(starts))
	for id, scope := range starts {
		require.Len(t, ends[id], 1)
		require.Equal(t, scope, ends[id][0].GetAction())
	}
	return out
}

func assertScanSuccess(t *testing.T, r *eventv1.AuditRecord, instance string, pages, empty, count float64) {
	t.Helper()
	v := r.GetNewValue().GetFields()
	require.Equal(t, eventv1.AuditRecord_RESULT_SUCCEEDED, r.GetResult())
	require.Equal(t, "SUCCEEDED", v["state"].GetStringValue())
	require.Equal(t, instance, v["instance"].GetStringValue())
	require.Equal(t, pages, v["pages"].GetNumberValue())
	require.Equal(t, empty, v["empty_pages"].GetNumberValue())
	require.Equal(t, count, v["rows"].GetNumberValue())
	require.Zero(t, v["errors"].GetNumberValue())
}

func dispatchScanFlow(t *testing.T, f *flow) {
	clk := &scanClock{Clock: f.clock, tick: make(chan time.Time, 1), ready: make(chan struct{}, 1)}
	d := dispatchWithHooks(t, f, uuid.Nil, clk)
	runScanCycles(t, f, d, clk)
	f.clock.Advance(time.Second)
	requireOK(t, d.Worker.CloseScans(t.Context()))
	rows := f.platformScans(t)
	require.Len(t, rows, 12)
	ends := scanEnds(t, rows)
	require.Len(t, ends, 3)
	for scope, pages := range map[string]float64{"dispatch_due": 3, "dispatch_pickup": 2, "dispatch_snapshot": 1} {
		records := ends[scope]
		require.Len(t, records, 2)
		assertScanSuccess(t, records[0], "dispatch-test", pages, pages, 0)
		assertScanSuccess(t, records[1], "dispatch-test", 1, 1, 0)
	}
}

func platformScanFlow(t *testing.T, f *flow) {
	ctx := t.Context()
	for range 3 {
		f.drain(t, 0)
	}
	require.Len(t, f.platformScans(t), 1)
	f.clock.Advance(14 * time.Second)
	r := f.route(t, f.channel(t), f.template(t))
	f.accept(t, f.request(r))
	work, err := f.system.Claim(ctx, 1)
	requireOK(t, err)
	require.Len(t, work, 1)
	require.Len(t, f.platformScans(t), 1)
	f.clock.Advance(time.Second)
	f.drain(t, 0)
	require.Len(t, f.platformScans(t), 3)
	requireOK(t, f.system.Reconcile(ctx))
	requireOK(t, f.system.Reconcile(ctx))

	// 破坏平台读取，应用审计池仍须保留完整失败结论且不写出底层 SQL 错误。
	f.clock.Advance(time.Second)
	f.platform.Close()
	_, err = f.system.Claim(ctx, 1)
	require.Error(t, err)
	requireOK(t, f.store.CloseScans(ctx))
	ends := scanEnds(t, f.platformScans(t))
	require.Len(t, ends["due_work"], 2)
	assertScanSuccess(t, ends["due_work"][0], "control-test", 4, 3, 1)
	failed := ends["due_work"][1]
	require.Equal(t, eventv1.AuditRecord_RESULT_FAILED, failed.GetResult())
	require.Equal(t, "FAILED", failed.GetNewValue().GetFields()["state"].GetStringValue())
	require.NotEmpty(t, failed.GetErrorReason())
	require.NotContains(t, failed.String(), err.Error())
	require.Equal(t, 1.0, failed.GetNewValue().GetFields()["errors"].GetNumberValue())
	require.Len(t, ends["due_orphans"], 1)
	require.Len(t, ends["due_metrics"], 2)
	for _, scope := range []string{"due_orphans", "due_metrics"} {
		for _, record := range ends[scope] {
			assertScanSuccess(t, record, "control-test", 1, 0, 1)
		}
	}
}

func missingScanAuditFlow(t *testing.T, f *flow) {
	ctx := t.Context()
	r := f.route(t, f.channel(t), f.template(t))
	f.accept(t, f.request(r))
	// 仅在本用例的独立数据库模拟平台审计 outbox 故障，租户业务和平台读取均未停。
	owner := f.migrationOwner.Gorm().WithContext(ctx)
	const block = "ALTER TABLE mq_outbox ADD CONSTRAINT ck_test_scan_hold " +
		"CHECK (subject <> 'audit.notify.scan.due_work') NOT VALID"
	const resume = "ALTER TABLE mq_outbox DROP CONSTRAINT ck_test_scan_hold"
	blocked := func() {
		t.Helper()
		requireOK(t, owner.Exec(block).Error)
		for range 2 {
			rows, err := f.system.Claim(ctx, 16)
			require.Error(t, err)
			require.Empty(t, rows)
		}
		var leases int
		requireOK(t, f.store.Tx(ctx, f.tenant, func(ctx context.Context) error {
			return f.business.Conn(ctx).Raw(
				"SELECT count(*) FROM notify_work WHERE tenant_id=? AND lease_until IS NOT NULL",
				f.tenant).Scan(&leases).Error
		}))
		require.Zero(t, leases)
		requireOK(t, owner.Exec(resume).Error)
	}
	blocked()
	require.Empty(t, f.platformScans(t))
	f.drain(t, 1)
	f.clock.Advance(15 * time.Second)
	blocked()
	require.Len(t, f.platformScans(t), 1)
	f.drain(t, 1)
	f.clock.Advance(time.Second)
	requireOK(t, f.store.CloseScans(ctx))
	ends := scanEnds(t, f.platformScans(t))
	require.Len(t, ends["due_work"], 2)
	for _, r := range ends["due_work"] {
		assertScanSuccess(t, r, "control-test", 1, 0, 1)
	}
	require.Len(t, f.hints, 1)
}

func orphanScanRetryFlow(t *testing.T, f *flow) {
	ctx := t.Context()
	owner := f.migrationOwner.Gorm().WithContext(ctx)
	// 此隔离库只拒绝巡检的结束记录，允许同轮 STARTED 及巡检完成进度提交。
	const block = "ALTER TABLE mq_outbox ADD CONSTRAINT ck_test_orphan_hold " +
		"CHECK (subject <> 'audit.notify.scan.due_orphans' OR position('SUCCEEDED'::bytea in payload)=0) NOT VALID"
	requireOK(t, owner.Exec(block).Error)
	require.Error(t, f.system.Reconcile(ctx))
	first := f.platformScans(t)
	require.Len(t, first, 1)
	require.Equal(t, "STARTED", first[0].GetNewValue().GetFields()["state"].GetStringValue())
	require.Equal(t, "due_orphans", first[0].GetAction())
	f.clock.Advance(time.Minute)
	require.Error(t, f.system.Reconcile(ctx))
	require.Len(t, f.platformScans(t), 1)
	requireOK(t, owner.Exec("ALTER TABLE mq_outbox DROP CONSTRAINT ck_test_orphan_hold").Error)
	requireOK(t, f.system.Reconcile(ctx))
	ends := scanEnds(t, f.platformScans(t))
	require.Len(t, ends["due_orphans"], 1)
	require.Len(t, ends["due_metrics"], 1)
	require.Equal(t, first[0].GetResourceName(), ends["due_orphans"][0].GetResourceName())
	for _, scope := range []string{"due_orphans", "due_metrics"} {
		assertScanSuccess(t, ends[scope][0], "control-test", 1, 1, 0)
	}
}
