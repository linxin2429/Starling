//go:build integration

package pg_test

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	proof "github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
	"github.com/linxin2429/Starling/services/data/internal/testutil"
)

func newJournal(t *testing.T, d *testutil.DB) (*pg.Journal, *proof.Baseline) {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Millisecond)
	j := &pg.Journal{DB: d.Writer, Clock: clock.NewFake(now), Epoch: idgen.New(), Owner: idgen.New(), Partitions: 2}
	b := &proof.Baseline{
		Epoch: j.Epoch.String(), BlockSize: 4096, CapturedAt: now.Add(-time.Hour),
		Receipts:    proof.Position{Name: mq.StreamIngestReceipts, CreatedAt: now.Add(-time.Hour)},
		ScriptRetry: proof.Position{Name: mq.StreamScriptRetry, CreatedAt: now.Add(-time.Hour)},
		GuardStream: proof.Position{Name: mq.StreamProcGuard, CreatedAt: now.Add(-time.Hour), LastSeq: 2},
	}
	for p := range 2 {
		pos := func(stream string) proof.Position {
			return proof.Position{
				Name: mq.PartitionStreamName(stream, p), CreatedAt: now.Add(-time.Hour),
			}
		}
		b.Uplink = append(b.Uplink, pos(mq.StreamUplink))
		b.Events = append(b.Events, pos(mq.StreamEvents))
		b.Plans = append(b.Plans, pos(mq.StreamProcPlan))
		b.Guards = append(b.Guards, proof.Guard{Epoch: b.Epoch, BlockSize: b.BlockSize, Partition: p, GuardSeq: int64(p + 1)})
	}
	require.NoError(t, j.Activate(t.Context(), b, []string{"p1", "p0"}))
	return j, b
}

func testIngest(t *testing.T, d *testutil.DB) {
	t.Run("apiColumns", func(t *testing.T) { checkProgressPrivileges(t, d) })
	ctx := t.Context()
	j, b := newJournal(t, d)
	require.NoError(t, j.Activate(ctx, b, []string{"p0", "p1"}))
	require.ErrorIs(t, j.BindWriter(ctx, [32]byte{}), coverage.ErrIdentity)
	require.NoError(t, j.BindWriter(ctx, [32]byte{2}))
	require.NoError(t, j.BindWriter(ctx, [32]byte{2}))
	require.ErrorIs(t, j.BindWriter(ctx, [32]byte{3}), coverage.ErrIdentity)
	require.ErrorIs(t, j.Activate(ctx, b, []string{"p1"}), coverage.ErrEvidence)
	for _, tx := range []string{
		"UPDATE ingest_health SET blocked=false", "DELETE FROM ingest_progress", "SELECT bits FROM ingest_bitmap",
		"SELECT baseline_digest FROM ingest_health", "DELETE FROM ingest_plan_gc", "UPDATE ingest_checkpoint SET state='ready'",
	} {
		require.Error(t, d.App.Conn(ctx).Exec(tx).Error)
		require.Error(t, d.Platform.Conn(ctx).Exec(tx).Error)
	}
	require.Error(t, d.Writer.Conn(ctx).Exec("DELETE FROM ingest_plan_gc").Error)
	require.Error(t, d.Writer.Conn(ctx).Exec("SELECT id FROM data_task").Error)
	stream := b.Uplink[0].Name
	batch := coverage.Completion{
		Stream: stream, Sequences: []int64{1, 3, 4, 8192, 8193, 9999999},
		MaxRetrySeq: 9, MaxEventSeq: []int64{11, 12},
	}
	count, changed, err := j.Confirm(ctx, []coverage.Completion{batch})
	require.NoError(t, err)
	assert.True(t, changed)
	assert.Equal(t, 3, count)
	_, changed, err = j.Confirm(ctx, []coverage.Completion{batch})
	require.NoError(t, err)
	assert.False(t, changed)
	progress := func(want int64) {
		t.Helper()
		var n int64
		require.NoError(t, d.Writer.Conn(ctx).Raw("SELECT contiguous_seq FROM ingest_progress WHERE stream=?", stream).Scan(&n).Error)
		assert.Equal(t, want, n)
	}
	progress(1)
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			var next []int64
			for s := int64(i + 2); s < 8192; s += 8 {
				next = append(next, s)
			}
			_, _, err := j.Confirm(ctx, []coverage.Completion{{Stream: stream, Sequences: next, MaxEventSeq: []int64{25, int64(i)}}})
			assert.NoError(t, err)
		})
	}
	wg.Wait()
	progress(8193)
	_, changed, err = j.Confirm(ctx, []coverage.Completion{batch})
	require.NoError(t, err)
	assert.False(t, changed)
	var ok bool
	require.NoError(t, d.Writer.Conn(ctx).Raw(`SELECT max_retry_seq=9 AND max_event_seq='{25,12}'
 FROM ingest_progress WHERE stream=?`, stream).Scan(&ok).Error)
	assert.True(t, ok)
	var pages int
	require.NoError(t, d.Writer.Conn(ctx).Raw("SELECT count(id) FROM ingest_bitmap").Scan(&pages).Error)
	assert.Equal(t, 2, pages)
	_, _, err = j.Confirm(ctx, []coverage.Completion{{Stream: "FAULT", Sequences: []int64{8194}}})
	require.ErrorIs(t, err, coverage.ErrEvidence)
	// 部分恢复不得把已激活的租约和上行前缀重置成原始清单。
	require.NoError(t, d.Migrator.Conn(ctx).Exec("DELETE FROM ingest_plan_gc WHERE source_partition=0").Error)
	require.ErrorIs(t, j.Activate(ctx, b, []string{"p0", "p1"}), coverage.ErrIdentity)
}

// checkProgressPrivileges 核验重放和检查点需要的全部列，既不能漏授，也不能因表级默认权限越界。
func checkProgressPrivileges(t *testing.T, d *testutil.DB) {
	t.Helper()
	for _, tc := range []struct {
		table   string
		columns []string
	}{
		{"ingest_progress", []string{
			"base_seq", "contiguous_seq", "frozen_reason", "source_epoch", "stream", "stream_created_at", "tail_seq",
		}},
		{"ingest_plan_gc", []string{
			"block_size", "guard_seq", "intent", "plan_created_at", "retired_through", "source_epoch", "source_partition",
		}},
	} {
		var columns []string
		db := d.App.Conn(t.Context())
		require.NoError(t, db.Raw(`SELECT attname::text FROM pg_attribute
            WHERE attrelid=?::regclass AND attnum>0 AND NOT attisdropped
                AND has_column_privilege(current_user,attrelid,attnum,'SELECT')
            ORDER BY attname::text COLLATE "C"`, tc.table).Scan(&columns).Error)
		require.Equal(t, tc.columns, columns, tc.table)
		var extra bool
		const query = `SELECT has_any_column_privilege(current_user,?::regclass,'INSERT,UPDATE,REFERENCES')
            OR has_table_privilege(current_user,?::regclass,'SELECT,DELETE,TRUNCATE')`
		require.NoError(t, db.Raw(query, tc.table, tc.table).Scan(&extra).Error)
		require.False(t, extra, tc.table)
	}
}
