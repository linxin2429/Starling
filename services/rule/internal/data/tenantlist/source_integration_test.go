//go:build integration

package tenantlist_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"gorm.io/gorm"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/services/rule/internal/data"
	"github.com/linxin2429/Starling/services/rule/internal/data/tenantlist"
	"github.com/linxin2429/Starling/services/rule/internal/data/workflow"
	"github.com/linxin2429/Starling/services/rule/internal/testkit"
)

// switchedWriter 只关断审计出站箱写入，候选库全程保持可用，验证审计失败时不会放行候选。
type switchedWriter struct {
	writer  *outbox.Writer
	offline bool
}

func (w *switchedWriter) Add(ctx context.Context, tx *gorm.DB, event mq.Event) error {
	if w.offline {
		return errors.New("test: audit offline")
	}
	return w.writer.Add(ctx, tx, event)
}

func auditEvents(t *testing.T, pool *db.DB) []*eventv1.AuditRecord {
	t.Helper()
	var rows []struct {
		Subject string
		Payload []byte
	}
	require.NoError(t, pool.InTx(db.WithTenant(t.Context(), audit.PlatformTenantID), func(ctx context.Context) error {
		return pool.Conn(ctx).Raw(`SELECT subject,payload FROM mq_outbox
    WHERE tenant_id=? ORDER BY created_at,id`, audit.PlatformTenantID).Scan(&rows).Error
	}, db.ReadOnly()))
	records := make([]*eventv1.AuditRecord, len(rows))
	for i := range rows {
		event := new(eventv1.AuditRecord)
		require.NoError(t, proto.Unmarshal(rows[i].Payload, event))
		require.Equal(t, audit.PlatformTenantID, event.GetTenantId())
		require.Equal(t, "rule", event.GetSource())
		require.Equal(t, "rule", event.GetActor().GetId())
		require.NotNil(t, event.GetNewValue())
		require.Equal(t, "audit.rule.scan."+event.GetAction(), rows[i].Subject)
		records[i] = event
	}
	return records
}

func TestTenantDiscoveryAudit(t *testing.T) {
	pools := testkit.Open(t)
	clk := clock.NewFake(clock.Real().Now().UTC())
	writer := &switchedWriter{writer: outbox.NewWriter(outbox.WriterOptions{Service: "rule", Clock: clk})}
	rec, err := audit.NewRecorder("rule", writer, audit.WithClock(clk))
	require.NoError(t, err)
	instance := idgen.NewString()
	sources, err := tenantlist.New(pools.App, pools.Platform, rec, instance)
	require.NoError(t, err)
	ctx := t.Context()
	rejectNested(t, pools, sources)
	catalog := &data.Store{DB: pools.App, Directory: &sources.Catalog, Clock: clk}
	work := workflow.NewStore(workflow.Options{
		DB: pools.App, WorkTenants: &sources.Workflow,
		ArchiveTenants: &sources.Archive, Clock: clk,
	})
	ids := []string{idgen.NewString(), idgen.NewString()}
	slices.Sort(ids)
	// 未开始审计时不可读取，即使此时目录为空也要返回错误。
	writer.offline = true
	_, err = catalog.Tenants(ctx, "", 128)
	require.Error(t, err)
	writer.offline = false
	require.Empty(t, auditEvents(t, pools.App))
	empty, err := catalog.Tenants(ctx, "", 128)
	require.NoError(t, err)
	require.Empty(t, empty)
	for _, id := range ids {
		require.NoError(t, catalog.Ensure(ctx, id))
	}
	// 模拟两次紧邻的跨租户分页。两次读取都计数，轮次内不再写开始审计。
	page, err := work.Tenants(ctx, "", 1)
	require.NoError(t, err)
	require.Equal(t, ids[:1], page)
	page, err = work.Tenants(ctx, page[0], 1)
	require.NoError(t, err)
	require.Equal(t, ids[1:], page)
	page, err = sources.Subscription.Tenants(ctx, "", 64)
	require.NoError(t, err)
	require.Equal(t, ids, page)
	require.NoError(t, work.CheckArchiveIntake(db.WithTenant(ctx, ids[0])))
	require.Len(t, auditEvents(t, pools.App), 4)
	// 审计结束暂不可写时，下一轮候选查询必须被阻断。
	clk.Advance(15 * time.Second)
	writer.offline = true
	page, err = work.Tenants(ctx, "", 128)
	require.Error(t, err)
	require.Empty(t, page)
	writer.offline = false
	page, err = work.Tenants(ctx, ids[1], 128)
	require.NoError(t, err)
	require.Empty(t, page)
	require.NoError(t, sources.Close(ctx))
	require.NoError(t, sources.Close(ctx))
	events := auditEvents(t, pools.App)
	require.Len(t, events, 10)
	assertRounds(t, events, instance, ids)
	failure(t, pools, rec, instance)
}

type counts struct {
	scope              string
	pages, empty, rows float64
}

func assertRounds(t *testing.T, events []*eventv1.AuditRecord, instance string, ids []string) {
	t.Helper()
	var starts, ends []string
	var got []counts
	for _, e := range events {
		p := e.GetNewValue().GetFields()
		require.Equal(t, "rule.iot/Scan", e.GetResourceType())
		require.Equal(t, "scans/"+p["round_id"].GetStringValue(), e.GetResourceName())
		require.Equal(t, instance, p["instance"].GetStringValue())
		require.Equal(t, e.GetAction(), p["scope"].GetStringValue())
		require.NotEmpty(t, p["started_at"].GetStringValue())
		for _, id := range ids {
			require.NotContains(t, e.String(), id)
		}
		if p["state"].GetStringValue() == "STARTED" {
			starts = append(starts, e.GetResourceName())
			continue
		}
		require.Equal(t, "SUCCEEDED", p["state"].GetStringValue())
		require.NotEmpty(t, p["finished_at"].GetStringValue())
		ends = append(ends, e.GetResourceName())
		got = append(got, counts{
			e.GetAction(), p["pages"].GetNumberValue(),
			p["empty_pages"].GetNumberValue(), p["rows"].GetNumberValue(),
		})
	}
	require.ElementsMatch(t, starts, ends)
	require.ElementsMatch(t, []counts{
		{"catalog_refresh", 1, 1, 0},
		{"workflow_dispatch", 2, 0, 2},
		{"workflow_dispatch", 1, 1, 0},
		{"subscription_maintenance", 1, 0, 2},
		{"archive_capacity", 1, 0, 2},
	}, got)
}

func failure(t *testing.T, pools *testkit.DB, rec *audit.Recorder, instance string) {
	t.Helper()
	ctx := t.Context()
	// 不具备跨租户资格的池在审计开始后拒读。轮次必须按失败结清，不能误作空轮。
	failed, err := tenantlist.New(pools.App, pools.DEK, rec, instance)
	require.NoError(t, err)
	ids, err := failed.Catalog.Tenants(ctx, "", 128)
	require.ErrorIs(t, err, db.ErrPlatformNotAllowed)
	require.Empty(t, ids)
	require.NoError(t, failed.Close(ctx))
	events := auditEvents(t, pools.App)
	require.Len(t, events, 12)
	n := 0
	for _, e := range events {
		if e.GetResult() != eventv1.AuditRecord_RESULT_FAILED {
			continue
		}
		n++
		p := e.GetNewValue().GetFields()
		require.Equal(t, "FAILED", p["state"].GetStringValue())
		require.NotEmpty(t, e.GetErrorReason())
		require.Equal(t, float64(1), p["pages"].GetNumberValue())
		require.Equal(t, float64(1), p["errors"].GetNumberValue())
		require.Zero(t, p["empty_pages"].GetNumberValue())
	}
	require.Equal(t, 1, n)
}

func rejectNested(t *testing.T, pools *testkit.DB, sources *tenantlist.Sources) {
	t.Helper()
	ctx := t.Context()
	_, err := tenantlist.New(pools.App, pools.App, nil, "")
	require.Error(t, err)
	_, err = tenantlist.New(pools.App, pools.Platform, nil, "")
	require.Error(t, err)
	var missing *tenantlist.Source
	_, err = missing.Tenants(ctx, "", 1)
	require.Error(t, err)
	_, err = sources.Workflow.Tenants(db.AsPlatform(ctx), "", 1)
	require.ErrorIs(t, err, db.ErrTenantMismatch)
	for _, limit := range []int{0, 501} {
		_, err = sources.Workflow.Tenants(ctx, "", limit)
		require.Error(t, err)
	}
	err = pools.App.InTx(db.WithTenant(ctx, idgen.NewString()), func(ctx context.Context) error {
		_, scanErr := sources.Workflow.Tenants(ctx, "", 1)
		return scanErr
	})
	require.ErrorIs(t, err, db.ErrTenantMismatch)
	require.Empty(t, auditEvents(t, pools.App))
}
