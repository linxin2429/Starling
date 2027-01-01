//go:build integration

package purge

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	"github.com/linxin2429/Starling/pkg/testutil"
)

// 编排方收到完成回执后，丢弃给参与方的第一次成功响应。
type lostReceipt struct {
	*Coordinator
	lost bool
}

func (c *lostReceipt) ReportPurge(ctx context.Context, req *commonv1.ReportPurgeRequest) (
	*commonv1.ReportPurgeResponse, error,
) {
	resp, err := c.Coordinator.ReportPurge(ctx, req)
	if err == nil && !c.lost && req.State == commonv1.ReportPurgeRequest_STATE_COMPLETED {
		c.lost = true
		return nil, errors.New("完成响应丢失")
	}
	return resp, err
}

func TestPurgePair(t *testing.T) {
	pg, err := testutil.StartPostgres(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, pg.Terminate()) })
	f := newParticipantFixture(t, pg)
	d := pg.NewDatabase(t)
	open := func(dsn string) *db.DB {
		cfg := db.DefaultConfig("coord")
		cfg.DSN, cfg.Password = dsn, d.Password
		pool, err := db.Open(t.Context(), cfg)
		require.NoError(t, err)
		t.Cleanup(pool.Close)
		return pool
	}
	ddl, err := CoordinatorSchema(d.AppRole(), d.PlatformRole(), d.PurgeRole())
	require.NoError(t, err)
	require.NoError(t, open(d.MigratorDSN).Gorm().WithContext(t.Context()).Exec(ddl+outbox.SchemaUp).Error)
	e := newCoordEnv(t, open(d.AppDSN), "iam")
	e.create(t)
	f.id, f.tenant = e.x.ID, e.x.TenantID
	f.cfg.Owners[tenantScopeTest] = &lostReceipt{Coordinator: e.Coordinator}
	f.request(t)
	require.ErrorContains(t, f.poll(f.ctx, true), "完成响应丢失")
	require.Equal(t, "cleared", f.load(t).State)
	require.NoError(t, e.report("data", 1, commonv1.ReportPurgeRequest_STATE_RUNNING, false))
	n, err := e.Reopen(e.ctx, e.clk.Now().Add(-time.Minute), "data")
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.EqualValues(t, 2, e.state(t).Round)
	require.Equal(t, commonv1.ResolvePurgeResponse_STATE_COMPLETED, e.resolve(t, "command").State)
	f.rows(t, f.tenant, 1)
	f.clk.Advance(time.Hour)
	f.run(t)
	require.Equal(t, "RESIDUE_REMAINS", f.load(t).BlockedReason)
	require.Equal(t, 1, f.rows(t, f.tenant, 0))
}
