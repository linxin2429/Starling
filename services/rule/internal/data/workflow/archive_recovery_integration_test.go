//go:build integration

package workflow

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq/outbox"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func archiveChecked(t *testing.T, x *rig, first bool, status string) wf.ArchiveRecord {
	t.Helper()
	rows, err := x.db.ClaimArchive(t.Context(), x.tenant, first)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.NoError(t, x.db.ApplyChecks(t.Context(), rows, []string{status}, true))
	return rows[0]
}

func planRepair(t *testing.T, x *rig) itemRef {
	t.Helper()
	item := publishedRevision(t, x)
	x.clk.Advance(70 * time.Second)
	r := archiveChecked(t, x, true, wf.Missing)
	require.Equal(t, item.ID.String(), r.ID)
	require.Equal(t, int64(123), r.StreamEpoch)
	require.Equal(t, int64(1), r.StreamSequence)
	x.clk.Advance(10 * time.Minute)
	archiveChecked(t, x, false, wf.Missing)
	return itemRef{x, item.ID.String()}
}

type itemRef struct {
	x  *rig
	id string
}

func (i itemRef) assertReplay(t *testing.T, state string, policy int64, leased bool) {
	t.Helper()
	x := i.x
	var row struct {
		State           string
		Policy, Number  int64
		Leased, HasData bool
	}
	require.NoError(t, x.db.transaction(t.Context(), x.tenant, func(_ context.Context, tx *gorm.DB) error {
		return one(tx.Raw(`SELECT r.status AS state, r.policy_revision AS policy,r.replay_no AS number,
            p.replay_lease_until>? AS leased, octet_length(r.payload)>0 AS has_data
            FROM rule_replay r JOIN rule_archive_pending p ON p.id=r.original_mid AND p.tenant_id=r.tenant_id
            WHERE r.tenant_id=? AND r.original_mid=?`, x.db.now(), x.tenant, i.id).Scan(&row))
	}))
	require.Equal(t, state, row.State)
	require.Equal(t, policy, row.Policy)
	require.Equal(t, int64(1), row.Number)
	require.Equal(t, leased, row.Leased)
	require.Equal(t, state == "PENDING", row.HasData)
}

func testArchivePolicyChangeAndDeferral(t *testing.T, s *Store, clk *clock.Fake) {
	t.Helper()
	ctx := t.Context()

	x := newRig(t, s, clk)
	item := planRepair(t, x)
	item.assertReplay(t, "PENDING", 1, false)
	pending := publishedRevision(t, x)
	clk.Advance(70 * time.Second)
	s.ReplayPolicy = 2
	_, ok, err := s.ClaimReplay(ctx, x.tenant)
	require.NoError(t, err)
	require.False(t, ok, "旧审计授权不得在策略更替后直接使用")
	archiveChecked(t, x, false, wf.Missing)
	item.assertReplay(t, "PENDING", 2, false)
	a, ok, err := s.ClaimReplay(ctx, x.tenant)
	require.NoError(t, err)
	require.True(t, ok)
	item.assertReplay(t, "PENDING", 2, true)
	b := archiveChecked(t, x, true, wf.Match)
	require.Equal(t, pending.ID.String(), b.ID, "单键补偿不应占用同租户首查租约")
	require.NoError(t, s.DeferReplay(ctx, a))
	item.assertReplay(t, "PENDING", 2, false)
	require.Error(t, s.DeferReplay(ctx, a))
	_, ok, err = s.ClaimReplay(ctx, x.tenant)
	require.NoError(t, err)
	require.False(t, ok)
	clk.Advance(time.Minute)
	archiveChecked(t, x, false, wf.Unknown)
	clk.Advance(time.Minute)
	archiveChecked(t, x, false, wf.Missing)
	_, ok, err = s.ClaimReplay(ctx, x.tenant)
	require.NoError(t, err)
	require.False(t, ok, "上一次是不完整查询时不能沿用旧发送计划")
	clk.Advance(time.Minute)
	archiveChecked(t, x, false, wf.Missing)
	a, ok, err = s.ClaimReplay(ctx, x.tenant)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, int64(1), a.Number)
	clk.Advance(time.Minute)
	s.ReplayPolicy = 3
	archiveChecked(t, x, false, wf.Missing)
	item.assertReplay(t, "PENDING", 3, false)
	retry, ok, err := s.ClaimReplay(ctx, x.tenant)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, a.Number, retry.Number)
	require.Equal(t, a.Data, retry.Data)
	require.Greater(t, retry.Lease, a.Lease)
	require.Error(t, s.DeferReplay(ctx, a))
	retry.ReplaySequence = 8
	require.NoError(t, s.Sent(ctx, retry, s.now()))
	item.assertReplay(t, "CONFIRMED", 3, false)
	require.Positive(t, archiveBytes(t, x), "补发已确认仍未核销")
	clk.Advance(time.Minute)
	done := archiveChecked(t, x, false, wf.Match)
	require.Equal(t, int64(8), done.ReplaySequence)
	require.Zero(t, archiveBytes(t, x))
}

func testArchiveGuardAndGapRetention(t *testing.T, s *Store, clk *clock.Fake) {
	t.Helper()
	ctx := t.Context()

	x := newRig(t, s, clk)
	item := publishedRevision(t, x)
	clk.Advance(8 * 24 * time.Hour)
	purgeArchiveItem(t, x, item)
	r := archiveChecked(t, x, true, wf.Missing)
	require.Equal(t, int64(123), r.StreamEpoch)
	require.Equal(t, int64(1), r.StreamSequence)
	clk.Advance(time.Minute)
	archiveChecked(t, x, false, wf.Missing)
	ref := itemRef{x, r.ID}
	ref.assertReplay(t, "PENDING", 1, false)
	clk.Advance(22 * 24 * time.Hour)
	archiveChecked(t, x, false, wf.Missing)
	ref.assertReplay(t, "CANCELED", 1, false)
	require.Positive(t, archiveBytes(t, x))
	require.NoError(t, s.CleanArchive(ctx, x.tenant))
	require.Positive(t, archiveBytes(t, x))
	require.NoError(t, s.transaction(ctx, x.tenant, func(_ context.Context, tx *gorm.DB) error {
		return one(tx.Raw(`SELECT g.id FROM rule_archive_gap g JOIN mq_outbox m
            ON m.tenant_id=g.tenant_id AND m.id=g.audit_id WHERE g.tenant_id=? AND g.record_id=?
            AND g.repaired_at IS NULL`, x.tenant, r.ID).Scan(&struct{ ID string }{}))
	}))
	clk.Advance(24 * time.Hour)
	archiveChecked(t, x, false, wf.Match)
	require.Zero(t, archiveBytes(t, x))
	require.NoError(t, s.transaction(ctx, x.tenant, func(_ context.Context, tx *gorm.DB) error {
		return one(tx.Raw(`SELECT id FROM rule_archive_gap WHERE tenant_id=? AND record_id=?
            AND repaired_at IS NOT NULL`, x.tenant, r.ID).Scan(&struct{ ID string }{}))
	}))
}

func purgeArchiveItem(t *testing.T, x *rig, item outbox.ArchiveItem) {
	t.Helper()
	require.NoError(t, x.db.transaction(t.Context(), x.tenant, func(ctx context.Context, tx *gorm.DB) error {
		if err := ArchiveGuard(ctx, tx, item); err != nil {
			return err
		}
		return one(tx.Exec("DELETE FROM mq_outbox WHERE tenant_id=? AND id=?", x.tenant, item.ID))
	}))
}
