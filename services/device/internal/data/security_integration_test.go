//go:build integration

package data_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/data"
)

type sampleEnv struct {
	*deviceEnv
	u       *biz.SecurityUsecase
	repo    *data.SecurityRepo
	clk     *clock.Fake
	tenant  uuid.UUID
	audits  []biz.AuditEntry
	windows []bool
}

func (e *sampleEnv) Record(_ context.Context, entries ...biz.AuditEntry) error {
	e.audits = append(e.audits, entries...)
	return nil
}

func (e *sampleEnv) SecurityWindow(complete bool) { e.windows = append(e.windows, complete) }

func newSampleEnv(t *testing.T) *sampleEnv {
	t.Helper()
	e := &sampleEnv{deviceEnv: newDeviceEnv(t), clk: clock.NewFake(testNow.Add(-time.Minute)), tenant: idgen.New()}
	d := data.New(e.db.App, e.clk, idgen.V7{})
	j := outbox.NewWriter(outbox.WriterOptions{Service: data.ServiceName, Clock: e.clk, IDs: idgen.V7{}})
	e.repo = data.NewSecurityRepo(d, j, e.db.Platform)
	e.u = biz.NewSecurityUsecase(biz.SecurityDeps{
		Tx: e.tx, Clock: e.clk, Repo: e.repo, Candidates: e.repo, Auditor: e, Metrics: e,
		Limits: func(_ context.Context, ids []uuid.UUID) (map[uuid.UUID]int64, error) {
			require.Equal(t, []uuid.UUID{e.tenant}, ids)
			return map[uuid.UUID]int64{e.tenant: 100}, nil
		},
	})
	return e
}

func (e *sampleEnv) window(boot uuid.UUID, end time.Time, n int64) biz.SecurityWindow {
	return biz.SecurityWindow{
		TenantID: e.tenant, BootID: boot, RequestID: uuid.New(), Start: end.Add(-time.Minute), End: end,
		AuthFailures: n, ShortSessions: n / 2, Complete: true,
	}
}

func TestSecurityReport(t *testing.T) {
	e := newSampleEnv(t)
	ctx := t.Context()
	w := e.window(idgen.New(), testNow, 20)
	e.clk.Set(testNow)
	_, err := e.u.Report(ctx, e.window(idgen.New(), testNow.Add(time.Minute), 1))
	require.Error(t, err)
	dup, err := e.u.Report(ctx, w)
	require.NoError(t, err)
	assert.False(t, dup)
	dup, err = e.u.Report(ctx, w)
	require.NoError(t, err)
	assert.True(t, dup)
	conflict := w
	conflict.AuthFailures++
	_, err = e.u.Report(ctx, conflict)
	require.ErrorIs(t, err, biz.ErrConflict)
	conflict = w
	conflict.RequestID = uuid.New()
	_, err = e.u.Report(ctx, conflict)
	require.ErrorIs(t, err, biz.ErrConflict)
	conflict = w
	conflict.BootID = idgen.New()
	_, err = e.u.Report(ctx, conflict)
	require.ErrorIs(t, err, biz.ErrConflict)
	conflict.TenantID = idgen.New()
	dup, err = e.u.Report(ctx, conflict)
	require.NoError(t, err)
	assert.False(t, dup)
	e.clk.Advance(30 * time.Second)
	dup, err = e.u.Report(ctx, w)
	require.NoError(t, err)
	assert.True(t, dup)
	_, err = e.u.Report(ctx, e.window(idgen.New(), testNow, 0))
	require.ErrorIs(t, err, biz.ErrSecurityWindowClosed)
}

func TestSecurityCollection(t *testing.T) {
	e := newSampleEnv(t)
	ctx := t.Context()
	a, b := idgen.New(), idgen.New()
	require.NoError(t, e.tx.InTx(ctx, e.tenant, func(ctx context.Context) error {
		return e.usage.AddDevices(ctx, e.tenant, 91, 100)
	}))
	for i := range 3 {
		end := testNow.Add(time.Duration(i-1) * time.Minute)
		e.clk.Set(end)
		_, err := e.u.Report(ctx, e.window(a, end, 40))
		require.NoError(t, err)
		if i != 2 {
			_, err = e.u.Report(ctx, e.window(b, end, 20))
			require.NoError(t, err)
		}
		e.clk.Advance(30 * time.Second)
		require.NoError(t, e.u.RunOnce(ctx))
		require.NoError(t, e.u.RunOnce(ctx))
	}
	assert.Equal(t, []bool{false, true, false}, e.windows)
	require.Len(t, e.audits, 6)
	for i, entry := range e.audits {
		assert.Equal(t, biz.PlatformTenantID, entry.TenantID)
		assert.Equal(t, "security.collected", entry.Entity+"."+entry.Action)
		stats := entry.New.(*biz.SecurityAudit)
		assert.Equal(t, 1, stats.Tenants)
		assert.EqualValues(t, []int{2, 0, 3, 0, 2, 0}[i], stats.Samples)
	}
	e.assertSamples(t)
	// 过保留期的原始桶与规范样本只能由本租户连接清理。
	e.clk.Set(testNow.Add(31*24*time.Hour + 90*time.Second))
	require.NoError(t, e.u.RunOnce(ctx))
	assert.EqualValues(t, 12, e.audits[6].New.(*biz.SecurityAudit).Deleted)
}

func (e *sampleEnv) assertSamples(t *testing.T) {
	t.Helper()
	rows, err := e.admin.Query(t.Context(), `SELECT o.payload FROM mq_outbox o
		JOIN security_sample s ON s.event_id=o.id AND s.tenant_id=o.tenant_id
		WHERE s.tenant_id=$1 AND o.subject='dom.device.security.sampled' ORDER BY s.window_end`, e.tenant)
	require.NoError(t, err)
	defer rows.Close()
	var n int
	for rows.Next() {
		n++
		var p []byte
		require.NoError(t, rows.Scan(&p))
		var de eventv1.DomainEvent
		require.NoError(t, proto.Unmarshal(p, &de))
		assert.Equal(t, e.tenant.String(), de.GetAggregateId())
		assert.Equal(t, "security", de.GetAggregateType())
		assert.Equal(t, "device", de.GetActor().GetId())
		var s eventv1.SecuritySample
		require.NoError(t, de.GetPayload().UnmarshalTo(&s))
		assert.Equal(t, e.tenant.String(), s.GetSubjectId())
		if !s.GetWindowEnd().AsTime().Equal(testNow) {
			assert.False(t, s.GetComplete())
			continue
		}
		assert.True(t, s.GetComplete())
		switch s.GetKind() {
		case eventv1.SecuritySample_KIND_AUTH_FAILURE:
			assert.EqualValues(t, 60, s.GetValue())
		case eventv1.SecuritySample_KIND_CONNECTION_FLAP:
			assert.EqualValues(t, 30, s.GetValue())
		case eventv1.SecuritySample_KIND_QUOTA_NEAR_LIMIT:
			assert.EqualValues(t, 91, s.GetValue())
			assert.EqualValues(t, 100, s.GetLimit())
			assert.Equal(t, eventv1.SecuritySample_SCOPE_DEVICE_COUNT, s.GetScope())
		default:
			t.Fatal("不属于 device 的安全样本")
		}
	}
	require.NoError(t, rows.Err())
	assert.Equal(t, 7, n)
}

func TestScopePurgeCompletePrefix(t *testing.T) {
	e := newSampleEnv(t)
	ctx := t.Context()
	e.exec(t, `INSERT INTO device_scope_clock(id,tenant_id,head_seq,floor_seq,changed_at,created_at,updated_at,
		created_by,updated_by) VALUES ($1,$2,502,0,$3,$3,$3,'s','s')`, idgen.New(), e.tenant, testNow)
	e.exec(t, `INSERT INTO device_scope_change(id,tenant_id,scope_seq,ordinal,part_count,kind,object_id,image,
		changed_at,created_at,updated_at,created_by,updated_by)
		SELECT gen_random_uuid(),$1,n,i,2,'member.added',gen_random_uuid(),'{}',
		CASE WHEN n=502 THEN $2::timestamptz ELSE $2::timestamptz-interval '8 days' END,
		$2,$2,'s','s' FROM generate_series(1,502) n CROSS JOIN generate_series(0,1) i`, e.tenant, testNow)
	floor := func() int {
		var v int
		require.NoError(t, e.admin.QueryRow(ctx, "SELECT floor_seq FROM device_scope_clock WHERE tenant_id=$1", e.tenant).Scan(&v))
		return v
	}
	require.NoError(t, e.u.RunOnce(ctx))
	assert.Equal(t, 500, floor())
	require.NoError(t, e.u.RunOnce(ctx))
	assert.Equal(t, 501, floor())
	e.clk.Advance(9 * 24 * time.Hour)
	e.exec(t, "DELETE FROM device_scope_change WHERE tenant_id=$1 AND scope_seq=502 AND ordinal=1", e.tenant)
	require.ErrorIs(t, e.u.RunOnce(ctx), biz.ErrRuleScopeGap)
	assert.Equal(t, 501, floor())
	assert.NotEmpty(t, e.audits[2].ErrorReason)
}

func TestSecurityRetirementEvidence(t *testing.T) {
	e := newSampleEnv(t)
	ctx := t.Context()
	boot := idgen.New()
	for i := range 11 {
		end := testNow.Add(time.Duration(i) * time.Minute)
		e.clk.Set(end)
		if i < 5 {
			w := e.window(boot, end, 0)
			if i == 3 {
				w.Retired = true
				_, err := e.u.Report(ctx, w)
				require.Error(t, err)
			}
			w.Retired = i == 4
			_, err := e.u.Report(ctx, w)
			require.NoError(t, err)
		}
		e.clk.Advance(30 * time.Second)
		require.NoError(t, e.u.RunOnce(ctx))
	}
	require.Equal(t, []bool{false, true, true, true, true}, e.windows)
}
