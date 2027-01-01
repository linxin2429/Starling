//go:build integration

package server

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/leader"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/data"
	"github.com/linxin2429/Starling/services/iam/internal/testutil"
)

type sampleElection struct {
	current bool
	stop    context.CancelFunc
}

func (e sampleElection) IsLeader() bool { return e.current }

func (e sampleElection) FencingToken(context.Context) (uint64, error) {
	if e.stop != nil {
		e.stop()
	}
	if !e.current {
		return 0, leader.ErrNotLeader
	}
	return 1, nil
}

type failingSecurityCount struct {
	biz.SecuritySampleRepo
	id  uuid.UUID
	err error
}

func (r failingSecurityCount) CountLoginFailures(ctx context.Context, id uuid.UUID, start, end time.Time,
) (int64, error) {
	if id == r.id {
		return 0, r.err
	}
	return r.SecuritySampleRepo.CountLoginFailures(ctx, id, start, end)
}

func TestSecuritySampleRound(t *testing.T) {
	ctx := t.Context()
	end := time.Date(2027, time.January, 1, 0, 0, 0, 0, time.UTC)
	// 分区维护只预建当月和未来月份。先在上月最后一分钟建库，再跨月封桶。
	clk := clock.NewFake(end.Add(-time.Minute))
	d := testutil.NewDB(t, pg, clk)
	clk.Set(end.Add(biz.SecurityWindowDelay))
	store := data.New(d.App, clk, idgen.V7{})
	writer := outbox.NewWriter(outbox.WriterOptions{Service: data.ServiceName, Clock: clk})
	rec, err := audit.NewRecorder(data.ServiceName, writer, audit.WithClock(clk))
	require.NoError(t, err)
	scan, err := audit.NewRound(audit.RoundOptions{
		App: d.App, Recorder: rec, Instance: "iam-test", Scope: "security_sample",
	})
	require.NoError(t, err)
	repo := data.NewSecuritySampleRepo(store)
	s := biz.SecuritySampler{
		Tx: data.NewTransactor(store), Tenants: data.NewTenantReader(store), Repo: repo,
		Events: data.NewEventPublisher(store, writer), Clock: clk, IDs: idgen.V7{},
	}
	seen := map[string]bool{}
	verify := func(state string, want map[string]float64) {
		t.Helper()
		var start, finish *eventv1.AuditRecord
		rows := cmdITAudits(t, d, biz.PlatformTenantID, "audit.iam.scan.security_sample")
		require.Len(t, rows, 2*(len(seen)+1))
		for _, row := range rows {
			if seen[row.GetResourceName()] {
				continue
			}
			require.Equal(t, "iam", row.GetActor().GetId())
			if row.GetNewValue().AsMap()["state"] == "STARTED" {
				start = row
			} else {
				finish = row
			}
		}
		require.NotNil(t, start)
		require.NotNil(t, finish)
		require.Equal(t, start.GetResourceName(), finish.GetResourceName())
		seen[start.GetResourceName()] = true
		v := finish.GetNewValue().AsMap()
		require.Equal(t, end.Format(time.RFC3339), v["window_end"])
		require.Equal(t, "iam-test", v["instance"])
		require.Equal(t, state, v["state"])
		if state != "SUCCEEDED" {
			require.Equal(t, eventv1.AuditRecord_RESULT_FAILED, finish.GetResult())
			require.NotEmpty(t, finish.GetErrorReason())
		}
		for k, n := range want {
			require.Equal(t, n, v[k], k)
		}
	}
	active := sampleElection{current: true}
	require.NoError(t, sampleLoginSecurity(ctx, scan, s, active))
	verify("SUCCEEDED", map[string]float64{"pages": 1, "rows": 0, "empty_pages": 1})

	a := d.CreateTenant(t, testutil.TenantSpec{})
	b := d.CreateTenant(t, testutil.TenantSpec{})
	d.CreateTenant(t, testutil.TenantSpec{State: "disabled"})
	require.NoError(t, d.App.Conn(ctx).Exec(`UPDATE tenant SET created_at=?,updated_at=?,updated_by='system:test'
 WHERE id IN ?`, end.Add(-time.Hour), end, []uuid.UUID{a, b}).Error)
	old := end.Add(-biz.SecurityRetention - time.Hour)
	oldRepo := data.NewSecuritySampleRepo(data.New(d.App, clock.NewFake(old), idgen.V7{}))
	require.NoError(t, s.Tx.InTx(ctx, a, func(ctx context.Context) error {
		_, err := oldRepo.SaveLoginSample(ctx, idgen.New(), biz.LoginSecuritySample{
			TenantID: a, WindowStart: old.Add(-time.Minute), WindowEnd: old,
		})
		return err
	}))
	boom := errors.New("sensitive-fixture")
	s.Repo = failingSecurityCount{SecuritySampleRepo: repo, id: b, err: boom}
	require.ErrorIs(t, sampleLoginSecurity(ctx, scan, s, active), boom)
	verify("FAILED", map[string]float64{"processed": 1, "rows": 3, "failed": 1, "skipped": 1, "deleted": 1})
	s.Repo = repo
	require.NoError(t, sampleLoginSecurity(ctx, scan, s, active))
	verify("SUCCEEDED", map[string]float64{"processed": 1, "duplicate": 1, "rows": 3, "skipped": 1, "deleted": 0})

	require.ErrorIs(t, sampleLoginSecurity(ctx, scan, s, sampleElection{}), leader.ErrNotLeader)
	verify("FAILED", map[string]float64{"processed": 0, "lost": 1})
	leaseCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	require.ErrorIs(t, sampleLoginSecurity(leaseCtx, scan, s, sampleElection{stop: cancel}), context.Canceled)
	verify("CANCELED", map[string]float64{"lost": 1})
	require.NoError(t, scan.Close(ctx))
	for _, row := range cmdITAudits(t, d, biz.PlatformTenantID, "audit.iam.scan.security_sample") {
		require.NotContains(t, row.String(), boom.Error())
		require.NotContains(t, row.String(), a.String())
		require.NotContains(t, row.String(), b.String())
	}
}
