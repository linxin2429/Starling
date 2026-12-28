//go:build integration

package subscription

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/mq"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

func recovery(t *testing.T, h *harness) {
	h.prepare(t)
	checkSLO(t, h)
	checkAppRevocation(t, h)
	checkRecovery(t, h)
	checkExpiry(t, h)
	checkWorker(t, h)
	checkRollback(t, h)
	checkEarlyObservation(t, h)
	checkIndependentGroups(t, h)
	checkEpochChange(t, h)
}

type verdict struct {
	IndexSloAt               time.Time
	IndexSloMet              bool
	WireBytes, ObservedBytes int64
}

func (h *harness) verdict(t *testing.T, a wf.Dispatch) verdict {
	t.Helper()
	var v verdict
	err := h.store.tx(t.Context(), h.k.Tenant, false, func(_ context.Context, tx *gorm.DB) error {
		return one(tx.Raw(`SELECT index_slo_at,index_slo_met,wire_bytes,observed_bytes FROM rule_sub_dispatch
       WHERE tenant_id=? AND action_id=?`, h.k.Tenant, a.ActionID).Scan(&v))
	})
	must(t, err)
	return v
}

func checkSLO(t *testing.T, h *harness) {
	t.Helper()
	ctx := t.Context()
	good := h.publish(t)
	passed := h.verdict(t, good)
	require.True(t, passed.IndexSloMet)
	require.NotZero(t, passed.IndexSloAt)
	require.Positive(t, passed.ObservedBytes)
	require.Less(t, passed.ObservedBytes, passed.WireBytes)
	late := h.action()
	must(t, h.freeze(t, late))
	h.tick(t)
	h.clk.Advance(3 * time.Second)
	pending, age, err := h.store.pending(ctx, h.k.Tenant)
	must(t, err)
	require.Equal(t, 1, pending)
	require.Equal(t, 3*time.Second, age)
	must(t, h.store.Sweep(ctx, h.k.Tenant))
	first := h.verdict(t, late)
	require.False(t, first.IndexSloMet)
	require.Equal(t, h.clk.Now(), first.IndexSloAt.UTC())
	h.clk.Advance(time.Second)
	h.tick(t)
	require.Equal(t, "SUCCEEDED", h.result(t, late).Status)
	complete := h.verdict(t, late)
	require.Equal(t, first.IndexSloAt, complete.IndexSloAt)
	require.False(t, complete.IndexSloMet)
	require.Positive(t, complete.ObservedBytes)
	must(t, h.store.Sweep(ctx, h.k.Tenant))
	require.Equal(t, complete, h.verdict(t, late))
}

func checkAppRevocation(t *testing.T, h *harness) {
	t.Helper()
	ctx := t.Context()
	batch := h.pull(t, 2)
	require.Len(t, batch.Messages, 2)
	second := receipt(t, batch.Messages[1])
	require.Zero(t, h.receive(t, "ack", second).Committed)
	active, err := h.store.holders(ctx, h.k.Tenant, holder{})
	must(t, err)
	require.Len(t, active, 1)
	rest, err := h.store.holders(ctx, h.k.Tenant, active[0])
	must(t, err)
	require.Empty(t, rest)
	stale := h.app
	stale.Epochs = biz.Epochs{Tenant: 7, Principal: 9, Grant: 8}
	must(t, h.store.Release(ctx, h.k, stale, biz.Revocation{Leases: true, Tickets: true}))
	require.Empty(t, h.pull(t, 1).Messages)
	h.auth.denied = h.app.ID
	must(t, h.store.Sweep(ctx, h.k.Tenant))
	h.auth.denied = ""
	leased := h.pull(t, 2)
	require.Len(t, leased.Messages, 1)
	require.Equal(t, int32(2), leased.Messages[0].Count)
	require.Equal(t, int64(1), leased.Messages[0].Position)
	require.NotEqual(t, batch.Messages[0].Token, leased.Messages[0].Token)
	report := h.receive(t, "ack", receipt(t, batch.Messages[0]))
	require.Equal(t, "STALE_RECEIPT", report.Results[0].Result)
	require.Equal(t, "ALREADY_ACKED", h.receive(t, "ack", second).Results[0].Result)
}

func checkRecovery(t *testing.T, h *harness) {
	t.Helper()
	ctx := t.Context()
	h.publish(t)
	h.publish(t)
	st, err := h.store.Get(ctx, biz.Query{Key: h.k, Method: "pull"})
	must(t, err)
	entry := st.Entries[3]
	drift := entry
	drift.Wire[0] ^= 1
	_, err = h.store.Resolve(ctx, h.k, drift, true)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	drift = entry
	drift.StreamEpoch = "restore-epoch"
	_, err = h.store.Resolve(ctx, h.k, drift, true)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	stream, err := h.store.Bus.JetStream().Stream(ctx, mq.StreamSub)
	must(t, err)
	must(t, stream.DeleteMsg(ctx, uint64(entry.Sequence)))
	proof, err := h.store.Resolve(ctx, h.k, drift, false)
	must(t, err)
	require.Equal(t, biz.GapRestore, proof.Cause)
	must(t, h.store.Missing(ctx, h.k, entry, proof.Cause))
	_, err = h.store.Get(ctx, biz.Query{Key: h.k, Method: "preview_seek", Target: 3})
	require.ErrorIs(t, err, biz.ErrInvalid)
	stale := st.Entries[4]
	wfCheck, ok := h.store.Actions.(*workflowCheck)
	require.True(t, ok)
	wfCheck.denied = true
	ev, err := h.store.Resolve(ctx, h.k, stale, true)
	must(t, err)
	require.Equal(t, biz.GapRevoked, ev.Cause)
	wfCheck.denied = false
	h.auth.denied = h.user.ID
	ev, err = h.store.Resolve(ctx, h.k, stale, true)
	must(t, err)
	require.Equal(t, biz.GapRevoked, ev.Cause)
	h.auth.denied = ""
	must(t, h.store.Missing(ctx, h.k, stale, ev.Cause))
	cfg := h.k
	cfg.Group = ""
	sub, err := h.store.Get(ctx, biz.Query{Key: cfg, Method: "get"})
	must(t, err)
	require.False(t, sub.Sub.Enabled)
	cmd := h.cmd("enable", h.user, sub.Sub.Revision)
	cmd.Key = cfg
	enabled, err := h.service.Manage(ctx, cmd, biz.Edit{})
	must(t, err)
	h.sub = enabled.Sub
}

func checkExpiry(t *testing.T, h *harness) {
	t.Helper()
	ctx := t.Context()
	h.publish(t)
	h.publish(t)
	a := h.action()
	a.Deadline = h.clk.Now().Add(time.Second)
	must(t, h.freeze(t, a))
	h.tick(t)
	h.clk.Advance(time.Second)
	h.tick(t)
	terminal := h.result(t, a)
	require.Equal(t, "FAILED", terminal.Status)
	require.Equal(t, string(biz.GapIndex), terminal.Reason)
	h.clk.Advance(2 * time.Hour)
	must(t, h.store.Sweep(ctx, h.k.Tenant))
	st, err := h.store.Get(ctx, biz.Query{Key: h.k, Method: "stats"})
	must(t, err)
	require.Equal(t, int64(8), st.Head.Floor)
	require.Empty(t, st.Entries)
	require.Zero(t, st.Group.Committed)
	require.Equal(t, int64(6), st.Describe(h.clk.Now()).Outstanding)
	require.Equal(t, int64(6), st.Stats.Missing)
	st, err = h.store.Get(ctx, biz.Query{Key: h.k, Method: "preview_seek"})
	must(t, err)
	require.NotNil(t, st.CurrentGap())
	require.Equal(t, biz.GapAge, st.CurrentGap().Cause)
	require.Equal(t, biz.Span{From: 1, Through: 1}, st.CurrentGap().Span)
	require.Nil(t, st.GapAt(2))
	require.NotNil(t, st.GapAt(3))
	require.Equal(t, biz.GapRestore, st.GapAt(3).Cause)
	require.NotNil(t, st.GapAt(4))
	require.Equal(t, biz.GapRevoked, st.GapAt(4).Cause)
	require.NotNil(t, st.GapAt(5))
	require.Equal(t, biz.Span{From: 5, Through: 6}, st.GapAt(5).Span)
	require.NotNil(t, st.GapAt(7))
	require.Equal(t, biz.GapIndex, st.GapAt(7).Cause)
	require.Equal(t, "GAP", h.pull(t, 1).State)
	must(t, h.store.Sweep(ctx, h.k.Tenant))
}

func checkWorker(t *testing.T, h *harness) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	ready := make(chan struct{})
	worker := &Worker{Store: h.store, Ready: ready, Logger: slog.New(slog.DiscardHandler)}
	require.NotEmpty(t, worker.Name())
	require.ErrorIs(t, worker.Check(ctx), biz.ErrUnavailable)
	must(t, worker.round(ctx))
	a := h.action()
	must(t, h.freeze(t, a))
	var group errgroup.Group
	group.Go(func() error { return worker.Run(ctx) })
	close(ready)
	require.Eventually(t, func() bool {
		result, err := h.store.Result(ctx, h.k.Tenant, a.ActionID)
		return err == nil && result.Status == "SUCCEEDED" && worker.Check(ctx) == nil
	}, 10*time.Second, time.Millisecond*10)
	h.clk.Advance(5 * time.Second)
	cancel()
	must(t, group.Wait())
	require.ErrorIs(t, worker.Check(t.Context()), biz.ErrUnavailable)
	worker.Ready = nil
	must(t, worker.Run(ctx))
}

func checkRollback(t *testing.T, h *harness) {
	t.Helper()
	ctx := t.Context()
	accepted := h.action()
	must(t, h.freeze(t, accepted))
	h.tick(t)
	queued := h.action()
	must(t, h.freeze(t, queued))
	allowed := h.store.Gate
	h.store.Gate = biz.Gate{}
	require.ErrorIs(t, h.freeze(t, h.action()), biz.ErrDenied)
	h.tick(t)
	require.Equal(t, "SUCCEEDED", h.result(t, accepted).Status)
	did, err := h.store.Tick(ctx, h.k.Tenant)
	must(t, err)
	require.False(t, did)
	require.Equal(t, "WAITING", h.result(t, queued).Status)
	h.store.Gate = allowed
	h.tick(t)
	h.tick(t)
	require.Equal(t, "SUCCEEDED", h.result(t, queued).Status)
}

// 移除发布许可须核销已提交回执、冻结尚未发布的请求，并在期限后正常完成清理。
func removal(t *testing.T, h *harness) {
	h.prepare(t)
	ctx := t.Context()
	accepted := h.action()
	must(t, h.freeze(t, accepted))
	h.tick(t)
	frozen := h.action()
	must(t, h.freeze(t, frozen))
	delete(h.store.Quotas, h.k.Tenant)
	w := Worker{Store: h.store, Logger: slog.New(slog.DiscardHandler)}
	must(t, w.round(ctx))
	require.Equal(t, "SUCCEEDED", h.result(t, accepted).Status)
	require.Equal(t, "WAITING", h.result(t, frozen).Status)
	require.ErrorIs(t, h.freeze(t, h.action()), biz.ErrQuota)
	h.clk.Advance(time.Minute)
	must(t, w.round(ctx))
	require.Equal(t, "FAILED", h.result(t, frozen).Status)
	st, err := h.store.Get(ctx, biz.Query{Key: h.k, Method: "pull"})
	must(t, err)
	require.Equal(t, int64(1), st.Head.Tail)
	entry := st.Entries[1]
	ref, err := reference(h.k, entry)
	must(t, err)
	raw, err := h.store.Bus.SubGet(ctx, ref)
	must(t, err)
	held := h.pull(t, 1)
	require.Len(t, held.Messages, 1)
	require.Equal(t, int64(1), h.receive(t, "ack", receipt(t, held.Messages[0])).Committed)
	_, err = h.service.Manage(ctx, h.cmd("pause", h.user, 1), biz.Edit{})
	must(t, err)
	_, err = h.service.Manage(ctx, h.cmd("delete_group", h.user, 2), biz.Edit{})
	must(t, err)
	h.k.Group = ""
	_, err = h.service.Manage(ctx, h.cmd("disable", h.user, 2), biz.Edit{})
	must(t, err)
	_, err = h.service.Manage(ctx, h.cmd("delete_subscription", h.user, 3), biz.Edit{})
	must(t, err)
	must(t, h.store.Sweep(ctx, h.k.Tenant))
	seen := func() error {
		return h.store.observe(ctx, &raw.Message, entry.Sequence, raw.PublishedAt, entry.CreatedNS)
	}
	must(t, seen())
	require.Equal(t, "SUCCEEDED", h.result(t, accepted).Status)
	entry.CreatedNS++
	require.ErrorIs(t, seen(), biz.ErrUnavailable)
}
