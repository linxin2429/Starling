//go:build integration

package data

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

func (f *setup) resendCursor(t *testing.T) {
	ctx, c, req := seedRule(t, f.now)
	r, now := f.r, f.now
	c.State = biz.Queued
	c.Rule.ReviewAt, c.Rule.ReviewTrigger = time.Time{}, ""
	assertOK(t, r.Create(ctx, c, req))
	later := c.Ref
	later.ID = idgen.NewV7At(now.Add(time.Second))
	for range 2 {
		staged, err := r.StageResend(ctx, later, 8, now)
		assertOK(t, err)
		require.True(t, staged)
	}
	rows, err := r.Scan(ctx, biz.SweepResend, biz.Pending{}, now, now, 5)
	assertOK(t, err)
	require.Len(t, rows, 1)
	ref := rows[0].Ref
	require.Equal(t, c.TenantID, ref.TenantID)
	more, err := r.Scan(ctx, biz.SweepResend, rows[0], now, now, 5)
	assertOK(t, err)
	require.Empty(t, more)
	other := ref
	other.TenantID = idgen.New()
	hidden, err := r.TakeResend(ctx, other, now, now.Add(time.Second))
	assertOK(t, err)
	require.Empty(t, hidden)
	pending, err := r.PendingResend(ctx, c.Ref)
	assertOK(t, err)
	require.True(t, pending)
	initial, err := r.TakeResend(ctx, ref, now, now.Add(time.Second))
	assertOK(t, err)
	require.NotEmpty(t, initial.Owner)
	require.Equal(t, c.ID, initial.Start, "续批先到不得越过队首")
	require.Equal(t, c.DeviceID, initial.DeviceID)
	otherPage, err := r.TakeResend(ctx, ref, now, now.Add(time.Second))
	assertOK(t, err)
	require.Empty(t, otherPage)
	_, err = r.StageResend(ctx, c.Ref, 9, now)
	require.ErrorAs(t, err, new(*biz.Deferred))
	now = now.Add(time.Second)
	recovered, err := r.TakeResend(ctx, ref, now, now.Add(time.Second))
	assertOK(t, err)
	require.NotEqual(t, initial.Owner, recovered.Owner)
	require.Equal(t, initial.Start, recovered.Start)
	require.ErrorIs(t, r.AdvanceResend(ctx, initial, later.ID, now, now.Add(time.Second)), biz.ErrConflict)
	assertOK(t, r.AdvanceResend(ctx, recovered, later.ID, now, now.Add(time.Second)))
	pending, err = r.PendingResend(ctx, c.Ref)
	assertOK(t, err)
	require.False(t, pending)
	for _, epoch := range []int64{8, 9, 8} {
		staged, err := r.StageResend(ctx, c.Ref, epoch, now)
		assertOK(t, err)
		require.True(t, staged)
	}
	early, err := r.TakeResend(ctx, ref, now, now.Add(time.Second))
	assertOK(t, err)
	require.Empty(t, early, "新会话不得重置限速窗口")
	now = now.Add(time.Second)
	next, err := r.TakeResend(ctx, ref, now, now.Add(time.Second))
	assertOK(t, err)
	require.Equal(t, int64(9), next.Epoch)
	require.Equal(t, c.ID, next.Start)
	assertOK(t, r.AdvanceResend(ctx, next, uuid.Nil, now, now.Add(time.Second)))
	now = now.Add(time.Second)
	expired, err := r.TakeResend(ctx, ref, now, now.Add(time.Second))
	assertOK(t, err)
	require.Empty(t, expired)
	rows, err = r.Scan(ctx, biz.SweepResend, biz.Pending{}, now, now, 5)
	assertOK(t, err)
	require.Empty(t, rows, "最后一批冷却结束后应清理")
}
