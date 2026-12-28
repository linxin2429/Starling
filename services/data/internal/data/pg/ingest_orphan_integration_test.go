//go:build integration

package pg_test

import (
	"context"
	"testing"
	"time"

	"github.com/linxin2429/Starling/pkg/db"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

func testOrphan(t *testing.T, d *testutil.DB) {
	ctx := t.Context()
	j, _ := newJournal(t, d)
	j.Clock = clock.Real()
	version, err := j.Acquire(ctx)
	require.NoError(t, err)
	count, err := j.Inspect(ctx, version)
	require.NoError(t, err)
	require.Zero(t, count)
	day := j.Clock.Now().UTC().Add(-24 * time.Hour).Format(time.DateOnly)
	const due = `INSERT INTO data_orphan_check(id,tenant_id,plan_day) VALUES (?,?,?)`
	platform := db.WithTenant(ctx, audit.PlatformTenantID)
	require.NoError(t, d.App.InTx(platform, func(ctx context.Context) error {
		return d.App.Conn(ctx).Exec(due, idgen.New(), audit.PlatformTenantID, day).Error
	}))
	const orphan = `INSERT INTO ingest_bitmap(id,progress_id,block_no,bits) VALUES(?,?,0,?)`
	require.NoError(t, d.Writer.Conn(ctx).Exec(orphan, idgen.New(), idgen.New(), make([]byte, 1024)).Error)
	const replay = `INSERT INTO data_dlq_replay_fence(id,tenant_id,source_epoch,source_partition,source_seq,stream,target_seq)
 VALUES (?,?,?,0,1,'UPLINK_0',2)`
	require.NoError(t, d.App.InTx(platform, func(ctx context.Context) error {
		return d.App.Conn(ctx).Exec(replay, idgen.New(), audit.PlatformTenantID, idgen.New()).Error
	}))
	for _, want := range []int64{0, 0, 1, 0, 1, 0} {
		got, err := j.Inspect(ctx, version)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	var done bool
	const check = `SELECT platform_started_at IS NOT NULL AND platform_findings=2 AND platform_day=plan_day
        AND platform_table=5 AND platform_cursor IS NULL FROM data_orphan_check WHERE tenant_id=?`
	require.NoError(t, d.App.InTx(platform, func(ctx context.Context) error {
		return d.App.Conn(ctx).Raw(check, audit.PlatformTenantID).Scan(&done).Error
	}))
	require.True(t, done)
}
