//go:build integration

package workflow

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/clock"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	"github.com/linxin2429/Starling/services/rule/internal/data/migrations"
	"github.com/linxin2429/Starling/services/rule/internal/testkit"
)

func TestArchiveMaintenance(t *testing.T) {
	dbs := testkit.Open(t)
	base, clk := integrationStoreWithDB(t, dbs)
	for _, tc := range []struct {
		name string
		run  func(*testing.T, *Store, *clock.Fake)
	}{
		{"budget", testArchiveBudget},
		{"deferral", testArchivePolicyChangeAndDeferral},
		{"cleanup", testArchiveScrubTerminalMaterials},
		{"gap", testArchiveGuardAndGapRetention},
		{"slots", testArchiveSlots},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clk.Advance(2 * time.Second)
			tc.run(t, NewStore(base.Options), clk)
		})
	}
	t.Run("partition", func(t *testing.T) {
		clk.Advance(2 * time.Second)
		x := newRig(t, base, clk)
		ctx := t.Context()
		start := base.now()
		item := publishedRevision(t, x)
		require.NoError(t, base.transaction(ctx, x.tenant, func(_ context.Context, tx *gorm.DB) error {
			return one(tx.Exec(`INSERT INTO rule_execution_log(id,tenant_id,execution_id,revision,operation,
                status,created_at,updated_at)
                SELECT ?,tenant_id,execution_id,execution_revision,'RESULT','SUCCEEDED',?,?
                FROM rule_archive_pending WHERE tenant_id=? AND id=?`, uid(), start, start, x.tenant, item.ID))
		}))
		specs := migrations.PartitionSpecs(dbs.Roles, dbs.Migrate, clk)
		for _, spec := range specs {
			if spec.Table != "rule_execution_log" {
				continue
			}
			end := start.Add(time.Second)
			ready, err := spec.BeforeDetach(ctx, start, end)
			require.NoError(t, err)
			require.False(t, ready)
			clk.Advance(70 * time.Second)
			archiveChecked(t, x, true, wf.Match)
			ready, err = spec.BeforeDetach(ctx, start, end)
			require.NoError(t, err)
			require.True(t, ready)
			return
		}
		t.Fatal("执行日志分区缺少回收判定")
	})
}

func testArchiveSlots(t *testing.T, s *Store, clk *clock.Fake) {
	t.Helper()
	ctx := t.Context()
	s.ArchiveBatch = 2
	x := newRig(t, s, clk)
	publishedRevision(t, x)
	publishedRevision(t, x)
	clk.Advance(time.Minute)
	for range s.ArchiveRPCPerSecond {
		ok, err := s.reserveCheck(ctx, true)
		require.NoError(t, err)
		require.True(t, ok)
	}
	rows, err := s.ClaimArchive(ctx, x.tenant, true)
	require.NoError(t, err)
	require.Empty(t, rows)
	clk.Advance(time.Second)
	rows, err = s.ClaimArchive(ctx, x.tenant, true)
	require.NoError(t, err)
	require.Len(t, rows, 2, "满批不再合并等待")
	require.NoError(t, s.ApplyChecks(ctx, rows, []string{wf.Missing, wf.Missing}, false))
	publishedRevision(t, x)
	clk.Advance(70 * time.Second)
	lanes := func() []string {
		keys, err := s.Pending(ctx, x.tenant)
		require.NoError(t, err)
		var out []string
		for _, key := range keys {
			if key == "ARCHIVE" || key == "RECHECK" {
				out = append(out, key)
			}
		}
		return out
	}
	require.Equal(t, []string{"RECHECK", "ARCHIVE"}, lanes())
	rows, err = s.ClaimArchive(ctx, x.tenant, false)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	require.NoError(t, s.releaseChecks(ctx, rows))
	require.Equal(t, []string{"ARCHIVE", "RECHECK"}, lanes())
}
