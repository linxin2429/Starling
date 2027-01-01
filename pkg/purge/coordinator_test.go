package purge

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
)

func coordinatorOptions(svc string, d *db.DB) CoordinatorOptions {
	return CoordinatorOptions{
		Service: svc, DB: d, Config: DefaultCoordinatorConfig(), Clock: clock.NewFake(time.Unix(1800000000, 0)),
		IDs: idgen.V7{}, ProductEmpty: func(context.Context, uuid.UUID, uuid.UUID) (bool, error) { return true, nil },
		CompleteTenant: func(context.Context, uuid.UUID, int32) error { return nil },
	}
}

func coordinatorCaller(ctx context.Context, svc string) context.Context {
	return principal.WithPrincipal(ctx, &principal.Principal{Type: principal.TypeService, ID: svc})
}

func TestCoordinatorOptions(t *testing.T) {
	_, err := CoordinatorSchema("app", "app", "deleter")
	require.Error(t, err)
	_, err = CoordinatorSchema("app", "platform", "deleter;")
	require.Error(t, err)
	opts := coordinatorOptions("iam", &db.DB{})
	for _, mutate := range []func(*CoordinatorOptions){
		func(o *CoordinatorOptions) { o.Clock = nil },
		func(o *CoordinatorOptions) { o.Service = "rule" },
		func(o *CoordinatorOptions) { o.CompleteTenant = nil },
		func(o *CoordinatorOptions) { o.Service = "product"; o.ProductEmpty = nil },
		func(o *CoordinatorOptions) { o.Config.PollInterval = 0 },
		func(o *CoordinatorOptions) { o.Config.ResendMax = time.Second },
		func(o *CoordinatorOptions) { o.Config.BackupRetention = 100 * 24 * time.Hour },
		func(o *CoordinatorOptions) { o.Config.DeviceWaitTimeout = 0 },
	} {
		copyOpts := opts
		mutate(&copyOpts)
		_, err := NewCoordinator(copyOpts)
		require.Error(t, err)
	}
	c, err := NewCoordinator(opts)
	require.NoError(t, err)
	require.Equal(t, 1, c.stageOf("data"))
	require.Equal(t, 2, c.stageOf("scheduler"))
	require.Equal(t, 3, c.stageOf("iam"))
	require.Zero(t, c.stageOf("apigw"))
	for _, tc := range []struct {
		attempt int32
		minutes int
	}{{1, 10}, {2, 20}, {3, 40}, {4, 60}, {12000, 60}} {
		require.Equal(t, time.Duration(tc.minutes)*time.Minute, c.backoff(tc.attempt))
	}
}

func TestCoordinatorValidation(t *testing.T) {
	c, err := NewCoordinator(coordinatorOptions("device", &db.DB{}))
	require.NoError(t, err)
	x := NewRun{ID: idgen.New(), TenantID: idgen.New(), RequestTime: c.opts.Clock.Now()}
	ctx := db.WithTenant(t.Context(), x.TenantID.String())
	require.Error(t, c.validateRun(ctx, x))
	x.DeviceIDs = []uuid.UUID{uuid.Nil}
	require.Error(t, c.validateRun(ctx, x))
	x.DeviceIDs = []uuid.UUID{x.ID, x.ID}
	require.Error(t, c.validateRun(ctx, x))
	x.DeviceIDs = []uuid.UUID{x.ID}
	require.NoError(t, c.validateRun(ctx, x))
	require.ErrorContains(t, c.Create(ctx, x), "业务事务")
	x.ID = uuid.Nil
	require.Error(t, c.validateRun(ctx, x))
	x.TenantID = uuid.MustParse(audit.PlatformTenantID)
	require.ErrorIs(t, c.validateRun(db.WithTenant(ctx, audit.PlatformTenantID), x), db.ErrTenantMismatch)
	_, err = c.ResolvePurge(ctx, nil)
	require.True(t, errorx.IsReason(err, errorx.ReasonPermissionDenied))
	_, err = c.ResolvePurge(coordinatorCaller(t.Context(), "data"), nil)
	require.True(t, errorx.IsReason(err, errorx.ReasonInvalidArgument))
	_, err = c.ReportPurge(coordinatorCaller(ctx, "data"), nil)
	require.ErrorIs(t, err, db.ErrTenantMismatch)
	_, err = c.ReportPurge(coordinatorCaller(t.Context(), "iam"), nil)
	require.True(t, errorx.IsReason(err, errorx.ReasonPermissionDenied))
	_, err = c.ReportPurge(coordinatorCaller(t.Context(), "data"), nil)
	require.True(t, errorx.IsReason(err, errorx.ReasonInvalidArgument))
	req := &commonv1.ReportPurgeRequest{
		TenantId: idgen.NewString(), PurgeId: idgen.NewString(), Round: 1,
		State: commonv1.ReportPurgeRequest_STATE_COMPLETED, ZeroDeletionVerified: true,
	}
	_, err = c.ReportPurge(coordinatorCaller(t.Context(), "data"), req)
	require.True(t, errorx.IsReason(err, errorx.ReasonInvalidArgument))
	req.Items = []*commonv1.PurgeItem{{DeletedCount: 1}}
	_, err = marshalItems(req)
	require.Error(t, err)
	req.State = commonv1.ReportPurgeRequest_STATE_VERIFYING
	_, err = marshalItems(req)
	require.Error(t, err)
}

func TestCoordinatorHeartbeat(t *testing.T) {
	now := time.Unix(1800000000, 0)
	s := stageSummary{}
	s.heartbeat(&now, now)
	earlier := now.Add(-time.Hour)
	s.heartbeat(&earlier, now)
	require.Equal(t, now.Add(time.Hour), s.deadline)
	require.False(t, s.resend)
	s.heartbeat(&earlier, now.Add(time.Hour))
	require.True(t, s.resend)
}
