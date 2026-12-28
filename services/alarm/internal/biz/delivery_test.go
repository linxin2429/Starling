package biz_test

import (
	"context"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/rollout"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/testutil"
)

func proof(v biz.Timer) biz.Proof {
	return biz.Proof{
		TenantID: v.TenantID, Key: v.Key, Kind: v.Kind, Version: v.Version, FireID: v.FireID,
		FireAt: v.FireAt, State: biz.Fired, PayloadDigest: sha256.Sum256(nil),
	}
}

func TestStorm(t *testing.T) {
	f := testutil.New()
	d := f.Definition()
	d.Storm = &biz.Storm{Window: 10 * time.Second, Threshold: 2}
	d.Spec.DeviceIDs = nil
	p := f.Publish(t, f.Create(t, biz.Policy, d))
	for range 3 {
		signal := f.Signal(p, 1, biz.Raise)
		signal.Object.DeviceID = idgen.NewString()
		f.Apply(t, signal)
	}
	f.Drain(t)
	require.Len(t, f.Memory.Instances, 3)
	require.Len(t, f.Memory.Candidates, 3)
	require.Empty(t, f.Memory.Notices)
	timer := one(t, f.Schedules)
	require.Equal(t, biz.StormTimer, timer.Kind)
	f.Clock.Advance(10 * time.Second)
	fire := proof(timer)
	require.NoError(t, f.Engine.Fire(t.Context(), fire))
	require.NoError(t, f.Engine.Fire(t.Context(), fire))
	f.Drain(t)
	n := one(t, f.Memory.Notices)
	require.Equal(t, int64(3), n.Count)
	require.True(t, one(t, f.Memory.Buckets).Done)
	require.Len(t, f.Memory.History, 6)
	allowed, _, err := f.Engine.CheckAuthorization(t.Context(), authorization(n))
	require.NoError(t, err)
	require.True(t, allowed)
	f.Denied = true
	allowed, _, err = f.Engine.CheckAuthorization(t.Context(), authorization(n))
	require.NoError(t, err)
	require.False(t, allowed)
	f.Clock.Advance(time.Minute)
	f.Drain(t)
	for id := range f.Memory.Instances {
		require.True(t, f.Memory.Instances[id].ReviewRequired)
	}
	require.Equal(t, "DELIVERED", one(t, f.Memory.Notices).Delivery.State)
}

func TestTimer(t *testing.T) {
	for _, mode := range []string{"due", "ack", "late", "missing", "paused", "early"} {
		t.Run(mode, func(t *testing.T) { runTimer(t, mode) })
	}
}

func runTimer(t *testing.T, mode string) {
	t.Helper()
	f := testutil.New()
	ctx, e := f.Context(t), f.Engine
	d := f.Definition()
	d.Escalations = []biz.Escalation{{Offset: 30 * time.Second, Route: d.Route}, {Offset: time.Minute, Route: d.Route}}
	p := f.Publish(t, f.Create(t, biz.Policy, d))
	i := f.Apply(t, f.Signal(p, 1, biz.Raise))
	f.Drain(t)
	scheduled := f.Schedules[i.AlarmID]
	require.Equal(t, biz.Registered, scheduled.State)
	hint := proof(scheduled)
	switch mode {
	case "ack":
		_, err := e.Handle(ctx, f.Command(i.AlarmID, "alarm", "ack"), biz.Operation{Kind: biz.Accepted, Expected: 1}, "")
		require.NoError(t, err)
		f.Drain(t)
		require.Equal(t, biz.Canceled, f.Schedules[i.AlarmID].State)
		require.NoError(t, e.Fire(ctx, hint))
	case "early":
		require.NoError(t, e.Fire(ctx, hint))
		require.Equal(t, biz.Verify, one(t, f.Memory.Timers).State)
		hint.State = "PENDING"
		f.Proofs[i.AlarmID] = hint
		f.Clock.Advance(time.Second)
		f.Drain(t)
		require.Equal(t, biz.Registered, one(t, f.Memory.Timers).State)
	case "late", "missing":
		if mode == "late" {
			f.Proofs[i.AlarmID] = hint
		}
		f.Clock.Advance(90 * time.Second)
		f.Drain(t)
		if mode == "missing" {
			require.Equal(t, biz.Review, one(t, f.Memory.Timers).State)
		} else {
			require.Equal(t, int32(2), one(t, f.Memory.Instances).Stage)
			require.Len(t, f.Memory.Notices, 2)
		}
	case "paused":
		e.Gate = rollout.Gate{}
		f.Clock.Advance(30 * time.Second)
		require.NoError(t, e.Fire(ctx, hint))
		f.Drain(t)
		require.Equal(t, biz.Verify, one(t, f.Memory.Timers).State)
		require.Len(t, f.Memory.Notices, 1)
	case "due":
		f.Clock.Advance(30 * time.Second)
		require.NoError(t, e.Fire(ctx, hint))
		f.Drain(t)
		require.Equal(t, int32(1), one(t, f.Memory.Instances).Stage)
		require.Len(t, f.Memory.Notices, 2)
		require.Equal(t, int64(2), f.Schedules[i.AlarmID].Version)
	}
}

func TestBlockedCandidates(t *testing.T) {
	for _, block := range []biz.Holds{{Parent: true}, {Uncertain: true}, {Quiet: true}} {
		f, p := fixture(t)
		f.Memory.Block = block
		f.Apply(t, f.Signal(p, 1, biz.Raise))
		f.Drain(t)
		require.Empty(t, f.Memory.Notices)
		f.Clock.Advance(30 * time.Second)
		if !block.Uncertain {
			f.Memory.Block = biz.Holds{}
		}
		f.Drain(t)
		require.Len(t, f.Memory.Notices, 1)
		require.Equal(t, biz.Resumed, f.Changes[len(f.Changes)-1].Record.Change)
		require.Equal(t, biz.Allowed, one(t, f.Memory.Instances).Disposition)
	}
}

func TestRetry(t *testing.T) {
	f, p := fixture(t)
	ctx, e := f.Context(t), f.Engine
	f.Apply(t, f.Signal(p, 1, biz.Raise))
	f.Drain(t)
	n := one(t, f.Memory.Notices)
	auth := authorization(n)
	auth.Digest = []byte("invalid")
	_, _, err := e.CheckAuthorization(ctx, auth)
	require.ErrorIs(t, err, biz.ErrNotFound)
	r, err := f.Receipt(ctx, n, "")
	require.NoError(t, err)
	r.State, r.Retryable, r.Digest = "FAILED", 1, []byte{1}
	require.NoError(t, e.Delivery(ctx, n.TenantID, r))
	require.NoError(t, e.Delivery(ctx, n.TenantID, r))
	r.Digest = []byte{2}
	require.ErrorIs(t, e.Delivery(ctx, n.TenantID, r), biz.ErrSignal)
	cmd := f.Command(n.ID, "notification", "retry")
	_, err = e.Retry(ctx, cmd, 2)
	require.ErrorIs(t, err, biz.ErrConflict)
	retried, err := e.Retry(ctx, cmd, 1)
	require.NoError(t, err)
	require.Equal(t, "DELIVERED", retried.State)
	require.Equal(t, int64(2), retried.Revision)
	_, err = e.Retry(ctx, cmd, 1)
	require.NoError(t, err)
	_, err = e.Retry(ctx, f.Command(n.ID, "notification", "retry"), 2)
	require.ErrorIs(t, err, biz.ErrState)
	f.Limited = true
	_, err = e.Retry(ctx, cmd, 1)
	require.ErrorIs(t, err, biz.ErrDenied)
}

type receiptSource struct {
	biz.Peers
	official biz.Receipt
	err      error
}

func (s *receiptSource) Receipt(context.Context, biz.Notification, string) (biz.Receipt, error) {
	return s.official, s.err
}

func TestVerifyReceipt(t *testing.T) {
	f, p := fixture(t)
	ctx, e := f.Context(t), f.Engine
	f.Apply(t, f.Signal(p, 1, biz.Raise))
	f.Drain(t)
	n := one(t, f.Memory.Notices)
	r, err := f.Receipt(ctx, n, "")
	require.NoError(t, err)
	r.Digest = []byte{1}
	probe := &receiptSource{Peers: f, err: biz.ErrUnavailable}
	e.Peers = probe
	v, err := e.VerifyReceipt(ctx, n.TenantID, r)
	require.NoError(t, err)
	require.NoError(t, e.Delivery(ctx, n.TenantID, v))
	r.State, r.Revision, r.Digest = "FAILED", 2, []byte{2}
	_, err = e.VerifyReceipt(ctx, n.TenantID, r)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	probe.err, probe.official = nil, v
	r.Revision = 3
	_, err = e.VerifyReceipt(ctx, n.TenantID, r)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	probe.official = r
	probe.official.Digest = []byte{3}
	_, err = e.VerifyReceipt(ctx, n.TenantID, r)
	require.ErrorIs(t, err, biz.ErrSignal)
	probe.official.State, probe.official.Revision = "DELIVERED", 4
	v, err = e.VerifyReceipt(ctx, n.TenantID, r)
	require.NoError(t, err)
	require.Equal(t, probe.official, v)
	require.NoError(t, e.Delivery(ctx, n.TenantID, v))
	_, err = e.VerifyReceipt(ctx, n.TenantID, r)
	require.NoError(t, err)
	require.Equal(t, int64(4), one(t, f.Memory.Notices).Delivery.Revision)
}

func TestReceiptUnknown(t *testing.T) {
	for _, mode := range []string{"empty", "accepted", "expired"} {
		t.Run(mode, func(t *testing.T) {
			f, p := fixture(t)
			ctx, e := f.Context(t), f.Engine
			f.Apply(t, f.Signal(p, 1, biz.Raise))
			f.Drain(t)
			n := one(t, f.Memory.Notices)
			if mode != "empty" {
				r, err := f.Receipt(ctx, n, "")
				require.NoError(t, err)
				r.State, r.Pending, r.Digest = "ACCEPTED", 1, []byte{1}
				r.ReconcileUntil = n.OccurredAt.Add(72 * time.Hour)
				require.NoError(t, e.Delivery(ctx, n.TenantID, r))
			}
			f.ReceiptError = biz.ErrNotFound
			f.Clock.Advance(time.Minute)
			f.Drain(t)
			before := one(t, f.Memory.Notices)
			require.False(t, before.Unconfirmed)
			f.Clock.Advance(24 * time.Hour)
			f.Drain(t)
			unconfirmed := one(t, f.Memory.Notices)
			require.True(t, unconfirmed.Unconfirmed)
			require.True(t, unconfirmed.NextCheck.After(f.Clock.Now()))
			state, reason := unconfirmed.DeliveryStatus()
			require.Equal(t, "UNKNOWN", state)
			require.Equal(t, "AWAIT_RECEIPT", reason)
			if mode != "empty" {
				require.Equal(t, before.Delivery, unconfirmed.Delivery)
			}
			count := len(f.Memory.History)
			f.Clock.Advance(24 * time.Hour)
			f.Drain(t)
			require.Len(t, f.Memory.History, count)
			if mode == "expired" {
				f.Clock.Advance(24 * time.Hour)
				f.Drain(t)
				require.Zero(t, one(t, f.Memory.Notices).NextCheck)
				return
			}
			f.ReceiptError = nil
			f.Clock.Advance(23 * time.Hour)
			f.Drain(t)
			got := one(t, f.Memory.Notices)
			require.False(t, got.Unconfirmed)
			require.Equal(t, "DELIVERED", got.Delivery.State)
			require.Len(t, f.Memory.History, count+1)
		})
	}
}

// 关闭批次期间不生成新意图，重新开放也必须服从原始过期时间。
func TestExpiredDispatch(t *testing.T) {
	f, p := fixture(t)
	id := f.Apply(t, f.Signal(p, 1, biz.Raise)).AlarmID
	gate := f.Engine.Gate
	f.Engine.Gate = rollout.Gate{}
	f.Drain(t)
	require.Empty(t, f.Memory.Notices)
	f.Clock.Advance(25 * time.Hour)
	f.Engine.Gate = gate
	f.Drain(t)
	require.Empty(t, f.Memory.Notices)
	require.Equal(t, biz.Expired, one(t, f.Memory.Candidates).Disposition)
	require.Equal(t, biz.Expired, f.Memory.Instances[id].Disposition)
	last := f.Memory.History[len(f.Memory.History)-1]
	require.Equal(t, biz.DecisionChanged, last.Change)
	require.Equal(t, biz.Expired, last.Reason)
}
