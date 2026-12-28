//go:build integration

package workflow

import (
	"context"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	"github.com/linxin2429/Starling/services/rule/internal/observe"
)

func publishedRevision(t *testing.T, x *rig) outbox.ArchiveItem {
	t.Helper()
	x.compile(t, definition(re.Node{ID: "done", Version: 1, Stop: &re.Stop{}}))
	ctx := t.Context()
	v, err := x.engine.Run(ctx, x.request())
	require.NoError(t, err)
	var item outbox.ArchiveItem
	require.NoError(t, x.db.transaction(ctx, x.tenant, func(_ context.Context, tx *gorm.DB) error {
		return one(tx.Raw(`UPDATE mq_outbox SET published_at=?,rule_stream_epoch=123,rule_stream_sequence=1
            WHERE tenant_id=? AND id IN (SELECT id FROM rule_archive_pending WHERE tenant_id=? AND execution_id=?)
            RETURNING id,tenant_id,published_at,subject,payload AS data`,
			x.db.now(), x.tenant, x.tenant, v.ID).Scan(&item))
	}))
	return item
}

func archiveBytes(t *testing.T, x *rig) int64 {
	t.Helper()
	var amount int64
	require.NoError(t, x.db.transaction(t.Context(), x.tenant, func(_ context.Context, tx *gorm.DB) error {
		u, err := usage(tx, x.tenant)
		if err != nil {
			return err
		}
		amount = u.Used
		var written int64
		if err := tx.Raw(`SELECT coalesce(sum(record_bytes),0) FROM rule_archive_pending
            WHERE tenant_id=? AND status<>'MATCH'`, x.tenant).Scan(&written).Error; err != nil {
			return err
		}
		require.Equal(t, written, amount)
		return nil
	}))
	return amount
}

func testArchiveBudget(t *testing.T, s *Store, clk *clock.Fake) {
	t.Helper()
	ctx := t.Context()

	reg := prometheus.NewRegistry()
	s.Metrics = observe.New(reg)
	x, y := newRig(t, s, clk), newRig(t, s, clk)
	publishedRevision(t, x)
	publishedRevision(t, y)
	total := archiveBytes(t, x) + archiveBytes(t, y)
	require.Positive(t, total)
	s.ArchiveReservedBytes = total * 100 / 90
	require.NoError(t, s.CheckArchiveIntake(ctx))
	require.True(t, errorx.IsReason(s.CheckExpansion(ctx, x.tenant), errorx.ReasonQuotaExceeded))
	s.ArchiveReservedBytes = total
	clk.Advance(time.Second)
	require.True(t, errorx.IsReason(s.CheckExpansion(db.WithTenant(ctx, y.tenant), y.tenant), errorx.ReasonQuotaExceeded))
	require.True(t, errorx.IsReason(s.CheckArchiveIntake(ctx), errorx.ReasonQuotaExceeded))
	checkGauge(t, reg, "iot_rule_archive_pending_bytes", total)
	checkGauge(t, reg, "iot_rule_archive_reserved_bytes", total)
	clk.Advance(59 * time.Second)
	rows, err := s.ClaimArchive(ctx, x.tenant, true)
	require.NoError(t, err)
	require.Empty(t, rows, "不足一批时最多等待十秒合并")
	clk.Advance(10 * time.Second)
	rows, err = s.ClaimArchive(ctx, x.tenant, true)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	stale := rows[0]
	stale.RecordBytes++
	require.Error(t, s.ApplyChecks(ctx, []wf.ArchiveRecord{stale}, []string{wf.Match}, true))
	require.Equal(t, total, archiveBytes(t, x)+archiveBytes(t, y))
	require.NoError(t, s.ApplyChecks(ctx, rows, []string{wf.Match}, true))
	require.Zero(t, archiveBytes(t, x))
	clk.Advance(time.Second)
	require.NoError(t, s.CheckArchiveIntake(ctx))
	require.NoError(t, s.CheckExpansion(ctx, y.tenant))
	checkGauge(t, reg, "iot_rule_archive_pending_bytes", archiveBytes(t, y))
	rows, err = s.ClaimArchive(ctx, y.tenant, true)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.NoError(t, s.ApplyChecks(ctx, rows, []string{wf.DigestConflict}, true))
	clk.Advance(time.Second)
	require.NoError(t, s.CheckArchiveIntake(ctx))
	checkGauge(t, reg, "iot_rule_archive_gaps", 1)
	require.Positive(t, archiveBytes(t, y))
	checkRate(t, s, clk)
}

func checkGauge(t *testing.T, reg *prometheus.Registry, name string, want int64) {
	t.Helper()
	families, err := reg.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() == name {
			require.InDelta(t, float64(want), family.Metric[0].Gauge.GetValue(), 0.01)
			return
		}
	}
	t.Fatalf("缺少指标 %s", name)
}

func checkRate(t *testing.T, s *Store, fake *clock.Fake) {
	t.Helper()
	ctx := t.Context()
	replica := NewStore(s.Options)
	reserve := func(store *Store, first, want bool) {
		t.Helper()
		ok, err := store.reserveCheck(ctx, first)
		require.NoError(t, err)
		require.Equal(t, want, ok)
	}
	reserve(s, true, true)
	reserve(replica, false, true)
	reserve(s, true, true)
	reserve(replica, true, false)
	reserve(s, false, true)
	reserve(s, false, false)

	fake.Advance(time.Second - time.Microsecond)
	reserve(replica, false, false)
	fake.Advance(time.Second + time.Microsecond)
	for range 4 {
		reserve(replica, true, true)
	}
	reserve(s, false, false)
}
