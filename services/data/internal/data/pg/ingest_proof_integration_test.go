//go:build integration

package pg_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	proof "github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

// 在独立测试库还原缺少新约束的旧备份，分别检查首次固定、重试和接管时的证据。
func testCheckpointProof(t *testing.T, d *testutil.DB) {
	ctx := t.Context()
	j, b := newJournal(t, d)
	j.Clock = clock.Real()
	api, _, q := newCoverage(t, d, j)
	lease, err := j.Acquire(ctx)
	require.NoError(t, err)
	p := &retirementProbe{t: t, j: j, guards: b.Guards, failGuard: true}
	r := pg.Retirer{Journal: j, Store: p, Audit: func(context.Context, pg.Retirement) {}}
	now := j.Clock.Now().Truncate(time.Millisecond)
	read := coverage.Read{
		ReadID: idgen.NewV7At(now), TenantID: q.TenantID, BindingID: idgen.New(), VersionID: idgen.New(),
		OccurrenceID: idgen.New(), Start: q.Start.Truncate(time.Millisecond), End: q.End.Truncate(time.Millisecond),
	}
	writer := d.Writer.Conn(ctx)
	const insert = `INSERT INTO ingest_checkpoint(id,source_epoch,cut_at,topology_digest,uplink,
    state,lease_version,observed_at) VALUES(?,?,?,?,'{4096,0}','ready',1,?)`
	args := []any{idgen.New(), j.Epoch, now, make([]byte, 32), now}
	require.Error(t, writer.Exec(insert, args...).Error)
	drop := "ALTER TABLE ingest_checkpoint DROP CONSTRAINT ck_ingest_checkpoint_proof"
	require.NoError(t, d.Migrator.Conn(ctx).Exec(drop).Error)
	require.NoError(t, writer.Exec(insert, args...).Error)
	deny := func() {
		t.Helper()
		_, err := api.Pin(ctx, read)
		require.ErrorIs(t, err, biz.ErrCoverageIncomplete)
		attempt := r
		require.ErrorIs(t, attempt.RunOnce(ctx, lease), coverage.ErrIdentity)
	}
	deny()
	const complete = `UPDATE ingest_checkpoint SET settled_at=now(),max_retry_seq=1,retry_seq=1,
       max_event_seq='{1,0}',events='{1,0}'`
	require.NoError(t, writer.Exec(complete).Error)
	deny()
	require.NoError(t, writer.Exec("UPDATE ingest_progress SET contiguous_seq=4096 WHERE stream='UPLINK_0'").Error)
	deny()
	require.NoError(t, writer.Exec("UPDATE ingest_progress SET contiguous_seq=1 WHERE stream='SCRIPT_RETRY'").Error)
	deny()
	require.NoError(t, writer.Exec("UPDATE ingest_progress SET contiguous_seq=1 WHERE stream='EVENTS_0'").Error)
	require.NoError(t, writer.Exec("UPDATE ingest_checkpoint SET max_event_seq='{2,0}'").Error)
	deny()
	require.NoError(t, writer.Exec(complete).Error)
	_, err = api.Pin(ctx, read)
	require.NoError(t, err)
	require.Empty(t, p.attempts)
	require.ErrorIs(t, r.RunOnce(ctx, lease), context.DeadlineExceeded)
	require.Len(t, p.attempts, 1)
	r = pg.Retirer{
		Journal: j, Store: p, Audit: func(context.Context, pg.Retirement) {},
		Recovery: &proof.GuardRecovery{CapturedAt: now.Add(time.Minute), Guards: p.guards},
	}
	require.NoError(t, writer.Exec("UPDATE ingest_checkpoint SET events=NULL").Error)
	deny()
	require.Len(t, p.attempts, 1)
}
