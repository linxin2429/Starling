//go:build integration

package data_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/dekstore"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	pkgtest "github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/data"
	"github.com/linxin2429/Starling/services/alarm/internal/testutil"
)

func testMaintenance(t *testing.T, pg *pkgtest.Postgres) {
	f, r := setup(t, pg)
	checkPlatformGrants(t, r.Platform)
	ctx := f.Context(t)
	keys, err := crypto.NewKeyring(1, map[uint32][]byte{1: crypto.GenerateKey()})
	require.NoError(t, err)
	deks, err := dekstore.New("alarm", r.App, nil, f.Clock, idgen.V7{})
	require.NoError(t, err)
	env, err := crypto.NewEnvelope(crypto.NewLocalKMS(keys), deks, f.Clock, crypto.DefaultEnvelopeConfig())
	require.NoError(t, err)
	f.Engine.Notes = data.Notes{Envelope: env}
	p := f.Publish(t, f.Create(t, biz.Policy, f.Definition()))
	s := f.Signal(p, 1, biz.Raise)
	result := f.Apply(t, s)
	f.Drain(t)
	f.Clock.Advance(time.Second)
	_, err = f.Engine.Handle(ctx, f.Command(result.AlarmID, "alarm", "acknowledged"), biz.Operation{Kind: biz.Accepted, Expected: 1}, "")
	testutil.OK(t, err)
	c := f.Command(result.AlarmID, "alarm", "noted")
	note := "待核验记录，\n需要现场确认"
	current, err := f.Engine.Handle(ctx, c, biz.Operation{Kind: biz.Noted, Expected: 2}, note)
	testutil.OK(t, err)
	require.Equal(t, biz.Handling, current.State)
	f.Clock.Advance(time.Second)
	q := biz.Query{Start: f.Clock.Now().Add(-time.Minute), End: f.Clock.Now(), AlarmID: result.AlarmID}
	rows, err := f.Engine.History(ctx, c, q, biz.RecordCursor{}, 100)
	testutil.OK(t, err)
	var text string
	for idx := range rows {
		rec := rows[idx]
		require.Empty(t, rec.NoteCipher)
		if rec.Change == biz.Noted {
			ref := f.Command(rec.ID, "record", "read")
			_, text, err = f.Engine.Note(ctx, ref, rec.CreatedAt)
			testutil.OK(t, err)
		}
	}
	require.Equal(t, note, text)
	policies := auditEvents(t, r, p.TenantID, "policy", "created")
	require.Len(t, policies, 1)
	require.Equal(t, "alarm.iot/AlarmPolicy", policies[0].GetResourceType())
	require.Equal(t, "alarmPolicies/"+p.ID, policies[0].GetResourceName())
	notes := auditEvents(t, r, p.TenantID, "alarm", "noted")
	require.Len(t, notes, 1)
	require.Equal(t, "alarms/"+result.AlarmID, notes[0].GetResourceName())
	require.NotContains(t, notes[0].String(), "待核验记录")
	require.NoError(t, r.ObservePartitions(ctx))
	require.NoError(t, r.ObservePending(ctx))
	checkScanAudit(t, r)
	checkInspection(t, r, f.User.TenantID)
	id := idgen.NewString()
	seen := 0
	for range 2 {
		err := r.Consume(ctx, p.TenantID, "alarm-timer", id, func(context.Context) error { seen++; return nil })
		testutil.OK(t, err)
	}
	require.Equal(t, 1, seen)
	f.Clock.Advance(31 * 24 * time.Hour)
	day := 24 * time.Hour
	n, err := r.Reclaim(ctx, p.TenantID, data.Retention{Records: 180 * day, Signals: 30 * day, Schedule: 90 * day, Changes: 30 * day})
	testutil.OK(t, err)
	require.Positive(t, n)
	got, err := f.Engine.SignalResult(ctx, p.TenantID, s.ActionID)
	testutil.OK(t, err)
	require.Equal(t, result.AlarmID, got.AlarmID)
	checkInspection(t, r, f.User.TenantID)
}

func checkInspection(t *testing.T, r *data.Repository, tenant string) {
	t.Helper()
	ctx := t.Context()
	err := r.InTx(ctx, tenant, func(ctx context.Context) error { return r.EnqueueInspection(ctx, 20261212) })
	require.ErrorIs(t, err, biz.ErrDenied)
	for range 10 {
		more, err := r.Inspect(ctx)
		testutil.OK(t, err)
		if !more {
			break
		}
	}
	for _, tid := range []string{tenant, audit.PlatformTenantID} {
		err := r.InTx(ctx, tid, func(ctx context.Context) error {
			var scanned, violations int64
			var state string
			err := r.App.Conn(ctx).Raw(`SELECT scanned,violations,reason FROM alarm_inspection
    WHERE tenant_id=? ORDER BY run_day DESC LIMIT 1`, tid).Row().Scan(&scanned, &violations, &state)
			if err != nil {
				return err
			}
			require.Positive(t, scanned)
			require.Zero(t, violations)
			require.Equal(t, "DONE", state)
			return nil
		})
		testutil.OK(t, err)
	}
}

// 使用真实平台连接逐列核对权限。查询规划阶段就必须拒绝访问，不依赖当前表内是否已有数据。
func checkPlatformGrants(t *testing.T, pool *db.DB) {
	t.Helper()
	ctx := db.AsPlatform(t.Context())
	var public []string
	err := pool.InTx(ctx, func(ctx context.Context) error {
		tx := pool.Conn(ctx)
		if err := tx.Exec("SELECT tenant_id,id,state,end_time,progress_time FROM alarm_task LIMIT 0").Error; err != nil {
			return err
		}
		return tx.Raw(`SELECT table_name || '.' || column_name FROM information_schema.column_privileges
        WHERE table_schema='public' AND table_name IN ('alarm_task','tenant_data_key')
        AND grantee=current_user AND privilege_type='SELECT' ORDER BY 1`).Scan(&public).Error
	}, db.ReadOnly())
	testutil.OK(t, err)
	require.Equal(t, []string{
		"alarm_task.end_time", "alarm_task.id", "alarm_task.progress_time", "alarm_task.state", "alarm_task.tenant_id",
	}, public)
	for _, query := range []string{
		"SELECT checkpoint FROM alarm_task LIMIT 0",
		"SELECT result FROM alarm_task LIMIT 0",
		"SELECT params FROM alarm_task LIMIT 0",
		"SELECT wrapped FROM tenant_data_key LIMIT 0",
		"SELECT tenant_id FROM tenant_data_key LIMIT 0",
		"SELECT body FROM alarm_export_row LIMIT 0",
		"SELECT tenant_id FROM alarm_export_row LIMIT 0",
		"SELECT id FROM alarm_work LIMIT 0",
		"SELECT tenant_id FROM alarm_instance_change LIMIT 0",
		"SELECT outcome FROM alarm_signal LIMIT 0",
		"SELECT snapshot FROM alarm_instance LIMIT 0",
	} {
		err := pool.InTx(ctx, func(ctx context.Context) error {
			return pool.Conn(ctx).Exec(query).Error
		}, db.ReadOnly())
		require.ErrorContains(t, err, "42501")
	}
}

func checkScanAudit(t *testing.T, r *data.Repository) {
	t.Helper()
	ctx := t.Context()
	missing := &data.Repository{Clock: r.Clock}
	require.ErrorIs(t, missing.EnableScanAudit(idgen.NewString()), biz.ErrInvalid)
	require.ErrorIs(t, missing.ObservePending(ctx), biz.ErrUnavailable)
	err := r.InTx(ctx, idgen.NewString(), func(ctx context.Context) error {
		return r.ObservePending(ctx)
	})
	require.ErrorIs(t, err, db.ErrInvalidTenant)
	require.ErrorIs(t, r.EnableScanAudit(idgen.NewString()), biz.ErrInvalid)
	_, err = r.TenantPage(ctx, "ffffffff-ffff-7fff-8fff-ffffffffffff")
	testutil.OK(t, err)
	started := auditEvents(t, r, audit.PlatformTenantID, "scan", "tenants")
	require.Len(t, started, 1)
	require.Equal(t, "STARTED", started[0].GetNewValue().GetFields()["state"].GetStringValue())
	_, err = r.TenantPage(ctx, "invalid")
	require.Error(t, err)
	testutil.OK(t, r.ObservePending(ctx))
	testutil.OK(t, r.FlushScanAudit(ctx))
	testutil.OK(t, r.FlushScanAudit(ctx))
	for _, scope := range []string{"due", "partitions", "pending", "tenants"} {
		entries := auditEvents(t, r, audit.PlatformTenantID, "scan", scope)
		require.Len(t, entries, 2, scope)
		require.Equal(t, entries[0].GetResourceName(), entries[1].GetResourceName())
		failed := 0
		for _, entry := range entries {
			require.Contains(t, entry.GetResourceName(), "scans/")
			require.Equal(t, "alarm", entry.GetActor().GetId())
			require.NotContains(t, entry.String(), "invalid")
			if entry.GetResult() == eventv1.AuditRecord_RESULT_FAILED {
				failed++
				require.NotEmpty(t, entry.GetErrorReason())
				fields := entry.GetNewValue().AsMap()
				require.Equal(t, "tenants", fields["scope"])
				require.Equal(t, "FAILED", fields["state"])
				require.Equal(t, float64(2), fields["pages"])
				require.Equal(t, float64(1), fields["empty_pages"])
				require.Equal(t, float64(1), fields["errors"])
				require.Equal(t, float64(0), fields["rows"])
				require.NotEmpty(t, fields["finished_at"])
			}
		}
		if scope == "tenants" {
			require.Equal(t, 1, failed)
		} else {
			require.Zero(t, failed)
		}
	}
}

func auditEvents(t *testing.T, r *data.Repository, tenant, entity, action string) []*eventv1.AuditRecord {
	t.Helper()
	var rows []struct{ Payload []byte }
	err := r.InTx(t.Context(), tenant, func(ctx context.Context) error {
		return r.App.Conn(ctx).Table("mq_outbox").Select("payload").Where("tenant_id=? AND subject=?",
			tenant, mq.AuditSubject("alarm", entity, action)).Scan(&rows).Error
	})
	testutil.OK(t, err)
	out := make([]*eventv1.AuditRecord, 0, len(rows))
	for i := range rows {
		msg := new(eventv1.AuditRecord)
		require.NoError(t, proto.Unmarshal(rows[i].Payload, msg))
		require.Equal(t, tenant, msg.GetTenantId())
		require.Equal(t, "alarm", msg.GetSource())
		require.Equal(t, action, msg.GetAction())
		out = append(out, msg)
	}
	return out
}
