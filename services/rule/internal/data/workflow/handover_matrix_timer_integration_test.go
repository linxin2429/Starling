//go:build integration

package workflow

import (
	"context"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/errorx"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
	"github.com/linxin2429/Starling/services/rule/internal/observe"
)

// missingTimer 始终查不到权威记录，用于核对证据期限。
type missingTimer struct{ *testScheduler }

func (missingTimer) Timer(context.Context, wf.Wake) (wf.TimerProof, error) {
	return wf.TimerProof{}, errorx.NotFound("TIMER_NOT_FOUND", "定时记录不存在")
}

// 到期证据缺失满 24 小时才阻断该代等待，提交一次只计数一次，之后不再自动结算。
func TestHandoverMatrixTimerProof(t *testing.T) {
	db, clk := integrationStore(t)
	reg := prometheus.NewRegistry()
	db.Metrics = observe.New(reg)
	x := newRig(t, db, clk)
	x.device()
	x.compile(t, monitor())
	sched := &testScheduler{}
	x.engine.Scheduler = missingTimer{sched}
	ctx := t.Context()
	_, err := x.engine.Process(ctx, x.point(12))
	require.NoError(t, err)
	x.tick(t, wf.Register)
	proof := sched.proof
	require.False(t, proof.FireAt.IsZero())

	clk.Set(proof.FireAt.Add(24*time.Hour - time.Millisecond))
	x.tick(t, wf.Lookup)
	x.assertWait(t, wf.Lookup, "TIMER_NOT_FOUND")
	require.Zero(t, blockedCount(t, reg, wf.TimerProofExpired))

	clk.Advance(time.Minute)
	wakes, err := db.ClaimTimers(ctx, x.tenant, wf.Lookup, 1)
	require.NoError(t, err)
	require.Len(t, wakes, 1)
	stale := wakes[0]
	stale.Lease--
	block := func(w wf.Wake) error {
		return db.ApplyTimer(ctx, w, wf.TimerProof{}, wf.Blocked, wf.TimerProofExpired, time.Time{})
	}
	require.Error(t, block(stale))
	x.assertWait(t, wf.Lookup, "TIMER_NOT_FOUND")
	require.Zero(t, blockedCount(t, reg, wf.TimerProofExpired))
	require.NoError(t, block(wakes[0]))
	require.NoError(t, block(wakes[0]))
	x.assertWait(t, wf.Blocked, wf.TimerProofExpired)
	require.Equal(t, 1.0, blockedCount(t, reg, wf.TimerProofExpired))

	// 迟到的通知不能让已阻断的等待继续，也不会产生动作。
	require.NoError(t, x.engine.ObserveTimer(ctx, proof))
	x.assertWait(t, wf.Blocked, wf.TimerProofExpired)
	for _, op := range []string{wf.Lookup, wf.Settle} {
		n, err := x.engine.TickTimers(ctx, x.tenant, op, 32)
		require.NoError(t, err)
		require.Zero(t, n)
	}
	require.False(t, x.checkpoint(t).Snapshot.Active)
}

func (x *rig) assertWait(t *testing.T, status, reason string) {
	t.Helper()
	var rows []struct{ Status, Reason string }
	require.NoError(t, x.db.transaction(t.Context(), x.tenant, func(_ context.Context, tx *gorm.DB) error {
		return tx.Raw("SELECT status,reason FROM rule_wait WHERE tenant_id=?", x.tenant).Scan(&rows).Error
	}))
	require.Len(t, rows, 1)
	require.Equal(t, status, rows[0].Status)
	require.Equal(t, reason, rows[0].Reason)
}

func blockedCount(t *testing.T, reg prometheus.Gatherer, reason string) float64 {
	t.Helper()
	families, err := reg.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != "iot_rule_catalog_blocked_total" {
			continue
		}
		for _, sample := range family.GetMetric() {
			if sample.GetLabel()[0].GetValue() == reason {
				return sample.GetCounter().GetValue()
			}
		}
	}
	t.Fatalf("缺少阻断原因 %s", reason)
	return 0
}
