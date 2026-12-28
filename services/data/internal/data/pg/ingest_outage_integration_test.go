//go:build integration

package pg_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

func testOutage(t *testing.T, d *testutil.DB) {
	ctx := t.Context()
	j, b := newJournal(t, d)
	j.Clock = clock.Real()
	api, _, q := newCoverage(t, d, j)
	q.Source = coverage.Raw
	confirmed := func(n int64) {
		t.Helper()
		v, err := api.Coverage(ctx, q)
		require.NoError(t, err)
		require.Equal(t, n, v.RepairSeq)
	}
	blocked := func() {
		t.Helper()
		_, err := api.Coverage(ctx, q)
		require.ErrorIs(t, err, biz.ErrUnavailable)
	}
	confirmed(0)
	require.NoError(t, j.Outage(ctx))
	require.NoError(t, j.Outage(ctx))
	blocked()
	lease, err := j.Acquire(ctx)
	require.NoError(t, err)
	require.NoError(t, j.Resume(ctx, lease))
	_, _, err = j.Confirm(ctx, []coverage.Completion{
		{Stream: b.Uplink[0].Name, Sequences: []int64{1, 2}, MaxEventSeq: []int64{1, 0}},
		{Stream: b.Uplink[1].Name, Sequences: []int64{1}, MaxEventSeq: []int64{0, 0}},
		{Stream: b.ScriptRetry.Name, Sequences: []int64{1}, MaxEventSeq: []int64{0, 0}},
	})
	require.NoError(t, err)
	require.NoError(t, j.Resume(ctx, lease))
	blocked()
	_, _, err = j.Confirm(ctx, []coverage.Completion{{Stream: b.Events[0].Name, Sequences: []int64{1}, Written: true}})
	require.NoError(t, err)
	require.NoError(t, j.Resume(ctx, lease))
	blocked()
	// 把恢复时间与建档时间向前拨过时钟容差。不能以是否成功查询 TDengine 替代实际写入及检查点。
	const elapsed = `UPDATE ingest_health SET resumed_at=resumed_at-interval '4 seconds' WHERE source_partition=0`
	require.NoError(t, d.Writer.Conn(ctx).Exec(elapsed).Error)
	require.NoError(t, d.Migrator.Conn(ctx).Exec(`UPDATE tenant_storage SET created_at=now()-interval '10 minutes'`).Error)
	sample := newStreamSample(j, b)
	r, err := j.Round(ctx, sample)
	require.NoError(t, err)
	require.False(t, r.Latest.IsZero())
	require.True(t, r.Blocked)
	blocked()
	require.NoError(t, j.Resume(ctx, lease))
	confirmed(1)
	require.NoError(t, j.Resume(ctx, lease))
	confirmed(1)
	require.NoError(t, d.Writer.Conn(ctx).Exec(`UPDATE ingest_health SET checked_at=now()-interval '20 seconds'`).Error)
	sample.data.At = j.Clock.Now()
	_, err = j.Round(ctx, sample)
	require.NoError(t, err)
	blocked()
	require.NoError(t, j.Reject(ctx, 1))
	_, _, err = j.Confirm(ctx, []coverage.Completion{{Stream: b.Events[0].Name, Sequences: []int64{2}, Written: true}})
	require.NoError(t, err)
	require.NoError(t, d.Writer.Conn(ctx).Exec(elapsed).Error)
	require.NoError(t, j.Resume(ctx, lease))
	_, err = api.Coverage(ctx, q)
	require.ErrorIs(t, err, biz.ErrCoverageIncomplete)
}
