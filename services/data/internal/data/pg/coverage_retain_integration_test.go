//go:build integration

package pg_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

func testRetain(t *testing.T, d *testutil.DB) {
	ctx := t.Context()
	j, _ := newJournal(t, d)
	api, writer, q := newCoverage(t, d, j)
	lease, err := j.Acquire(ctx)
	require.NoError(t, err)
	page, err := j.RepairTenants(ctx, lease, uuid.Nil)
	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{q.TenantID}, page)
	page, err = j.RepairTenants(ctx, lease, q.TenantID)
	require.NoError(t, err)
	require.Empty(t, page)
	initial := j.Clock.Now()
	forward := clock.NewFake(initial.Add(30 * 24 * time.Hour))
	writer.Clock = forward
	api.Clock = forward
	require.NoError(t, d.Writer.Conn(ctx).Exec("UPDATE ingest_health SET checked_at=?", forward.Now()).Error)
	t.Run("rolling", func(t *testing.T) {
		checkRollingRaw(t, d, writer, j.Epoch, q.TenantID, forward.Now())
	})
	require.NoError(t, writer.Recover(ctx, q.TenantID))
	q.Start = time.Time{}
	for _, source := range []string{coverage.Status, coverage.Mirror, coverage.Event, coverage.Raw} {
		q.Source = source
		v, err := api.Coverage(ctx, q)
		require.NoError(t, err)
		margin := 24 * time.Hour
		if source == coverage.Event || source == coverage.Raw {
			margin = 48 * time.Hour
		}
		require.True(t, v.CompleteFrom.Equal(initial.Add(margin)), "%s: %v", source, v.CompleteFrom)
	}
	// 主库时刻即使被回拨也不能把先前已证的过期范围重新开放。
	api.Clock = j.Clock
	require.NoError(t, d.Writer.Conn(ctx).Exec("UPDATE ingest_health SET checked_at=?", initial).Error)
	_, err = api.Coverage(ctx, q)
	require.ErrorIs(t, err, biz.ErrCoverageIncomplete)
	require.Error(t, d.Writer.Conn(ctx).Exec("UPDATE ingest_health SET db_timeline='FFFFFFFF'").Error)
	require.NoError(t, d.Migrator.Conn(ctx).Exec("UPDATE ingest_health SET db_timeline='FFFFFFFF'").Error)
	require.ErrorIs(t, j.Probe(ctx), coverage.ErrIdentity)
	_, _, err = j.Confirm(ctx, []coverage.Completion{{Stream: "EVENTS_0", Sequences: []int64{1}}})
	require.ErrorIs(t, err, coverage.ErrIdentity)
	_, err = api.Coverage(ctx, q)
	require.ErrorIs(t, err, biz.ErrUnavailable)
}

// 复现旧读取者在周期刷新之前的下界算法。单一 d30 档位，租户级主库证据与一天余量取较晚者。
func checkRollingRaw(t *testing.T, d *testutil.DB, writer pg.Evidence, epoch, tenant uuid.UUID, now time.Time) {
	ctx := t.Context()
	oldCut := now.Add(-29 * 24 * time.Hour)
	legacy := func() time.Time {
		t.Helper()
		var end time.Time
		require.NoError(t, d.App.InTx(db.WithTenant(ctx, tenant.String()), func(ctx context.Context) error {
			const query = `SELECT GREATEST(?::timestamptz,max(GREATEST(complete_from,source_from,model_from,loss_through)))
 FROM data_coverage WHERE tenant_id=? AND source_epoch=? AND source='raw'
 AND product_id IS NULL AND property_path IS NULL`
			return d.App.Conn(ctx).Raw(query, oldCut, tenant, epoch).Scan(&end).Error
		}))
		return end.UTC()
	}
	discarded := oldCut.Add(12 * time.Hour)
	end := discarded.Add(time.Millisecond)
	bounds := map[uuid.UUID]time.Time{tenant: end}
	require.Equal(t, oldCut, legacy())
	require.Error(t, writer.RetainRaw(ctx, idgen.New(), bounds))
	require.Equal(t, oldCut, legacy(), "错误代次不能改变读取范围")
	require.NoError(t, writer.RetainRaw(ctx, epoch, bounds))
	require.Equal(t, end, legacy(), "旧读取者必须排除被丢弃的毫秒")
	bounds[tenant] = end.Add(-time.Hour)
	require.NoError(t, writer.RetainRaw(ctx, epoch, bounds))
	require.Equal(t, end, legacy(), "迟到的重投与回退不能重新开放区间")
	bounds[tenant] = end.Add(time.Millisecond)
	require.NoError(t, writer.RetainRaw(ctx, epoch, bounds))
	require.Equal(t, bounds[tenant], legacy())
}

func testBacklog(t *testing.T, d *testutil.DB) {
	ctx := t.Context()
	j, b := newJournal(t, d)
	j.Clock = clock.Real()
	ids := make([]string, 101)
	for i := range ids {
		ids[i] = idgen.NewString()
	}
	const prior = `INSERT INTO ingest_checkpoint(id,source_epoch,cut_at,topology_digest,
       uplink,state,lease_version,observed_at,events,retry_seq,max_retry_seq,max_event_seq)
        SELECT p.id,?,now()-p.n*interval '1 minute',?,'{0,0}','events',1,now(),
        '{1,0}',0,0,'{1,0}' FROM unnest(?::uuid[]) WITH ORDINALITY AS p(id,n)`
	require.NoError(t, d.Migrator.Conn(ctx).Exec(prior, j.Epoch, make([]byte, 32), "{"+strings.Join(ids, ",")+"}").Error)
	_, _, err := j.Confirm(ctx, []coverage.Completion{
		{Stream: b.Uplink[0].Name, Sequences: []int64{1, 2}, MaxEventSeq: []int64{1, 0}},
		{Stream: b.Uplink[1].Name, Sequences: []int64{1}, MaxEventSeq: []int64{0, 0}},
		{Stream: b.ScriptRetry.Name, Sequences: []int64{1}, MaxEventSeq: []int64{0, 0}},
	})
	require.NoError(t, err)
	r, err := j.Round(ctx, newStreamSample(j, b))
	require.NoError(t, err)
	require.True(t, r.Latest.IsZero())
	require.EqualValues(t, 1, r.EventsMissing)
	var ready bool
	const state = `SELECT count(id)=102 FROM ingest_checkpoint WHERE state='events'`
	require.NoError(t, d.Writer.Conn(ctx).Raw(state).Scan(&ready).Error)
	require.True(t, ready)
}
