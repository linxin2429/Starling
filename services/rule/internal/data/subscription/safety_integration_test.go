//go:build integration

package subscription

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
)

func (h *harness) window(t *testing.T) *biz.Snapshot {
	t.Helper()
	st, err := h.store.Get(t.Context(), biz.Query{Key: h.k, Method: "pull"})
	must(t, err)
	return st
}

func (h *harness) shrink(t *testing.T, count int32) {
	t.Helper()
	ctx := t.Context()
	c := h.cmd("update_subscription", h.user, h.sub.Revision)
	c.Key.Group = ""
	r := biz.Retention{Duration: time.Hour, Count: count}
	st, err := h.store.Get(ctx, biz.Query{Key: c.Key, Method: "preview_retention", Retention: r})
	must(t, err)
	preview, err := st.PreviewRetention(r)
	must(t, err)
	c.Reason = "核对保留淘汰"
	edit := biz.Edit{
		Sub: biz.Subscription{Retention: r}, Mask: []string{"max_messages", "retention_duration"},
		Digest: preview.Digest, AcceptLoss: true,
	}
	out, err := h.service.Manage(ctx, c, edit)
	must(t, err)
	h.sub = out.Sub
}

func (h *harness) earliestGroup(t *testing.T, display string) string {
	t.Helper()
	c := h.cmd("create_group", h.user, 0)
	c.Key.Group = ""
	g := biz.Group{DisplayName: display, Start: "EARLIEST", Window: 1, Apps: []string{h.app.ID}}
	out, err := h.service.Manage(t.Context(), c, biz.Edit{Group: g})
	must(t, err)
	return out.View.Group.ID
}

func (h *harness) consumeFirst(t *testing.T, revision, generation int64) {
	t.Helper()
	ctx := t.Context()
	batch, _, err := h.service.Pull(ctx, h.cmd("pull", h.app, revision), 1, 0, false)
	must(t, err)
	require.Len(t, batch.Messages, 1)
	ack := receipt(t, batch.Messages[0])
	out, _, err := h.service.Receive(ctx, h.cmd("ack", h.app, revision), generation, []biz.Receipt{ack})
	must(t, err)
	require.Equal(t, int64(1), out.Committed)
}

func historyGaps(t *testing.T, h *harness) {
	ctx := t.Context()
	h.prepare(t)
	for range 3 {
		h.publish(t)
	}
	entry := h.window(t).Entries[2]
	b := h.pull(t, 2)
	require.Equal(t, int64(2), h.receive(t, "ack", receipt(t, b.Messages[0]), receipt(t, b.Messages[1])).Committed)
	original := h.k.Group
	must(t, h.store.Missing(ctx, h.k, entry, biz.GapEvicted))
	require.Empty(t, h.window(t).Gaps)
	h.k.Group = h.earliestGroup(t, "后建窗口")
	late := h.k.Group
	h.consumeFirst(t, 1, 1)
	// 旧代已确认 2，回退后仍须报告这个物理缺口。
	h.k.Group = original
	_, err := h.service.Manage(ctx, h.cmd("pause", h.user, 1), biz.Edit{})
	must(t, err)
	st, err := h.store.Get(ctx, biz.Query{Key: h.k, Method: "preview_seek", Target: 1})
	must(t, err)
	preview, err := st.PreviewSeek(1)
	must(t, err)
	_, err = h.service.Manage(ctx, h.cmd("seek", h.user, 2), biz.Edit{Seek: biz.Seek{
		Target: 1, Generation: 1,
		Digest: preview.Digest, AcceptDuplicates: true, Reason: "检查旧缺口",
	}})
	must(t, err)
	_, err = h.service.Manage(ctx, h.cmd("resume", h.user, 3), biz.Edit{})
	must(t, err)
	h.consumeFirst(t, 4, 2)
	h.shrink(t, 1)
	must(t, h.store.Sweep(ctx, h.k.Tenant))
	for _, group := range []string{original, late} {
		h.k.Group = group
		st = h.window(t)
		require.NotContains(t, st.Entries, int64(2))
		g := st.CurrentGap()
		require.NotNil(t, g)
		require.Equal(t, biz.GapEvicted, g.Cause)
		require.Equal(t, biz.Span{From: 2, Through: 2}, g.Span)
		require.Equal(t, st.Group.Generation, g.Generation)
	}
}

func sendGuards(t *testing.T, h *harness) {
	ctx := t.Context()
	h.prepare(t)
	h.publish(t)
	origin, ok := h.store.Actions.(*workflowCheck)
	require.True(t, ok)
	origin.expired = true
	_, _, err := h.service.Pull(ctx, h.cmd("pull", h.app, 1), 1, 0, false)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	origin.expired = false
	st := h.window(t)
	require.Empty(t, st.Gaps)
	require.Zero(t, st.Group.Issued)
	require.True(t, st.Entries[1].Ready)
	b, p, err := h.service.Pull(ctx, h.cmd("pull", h.app, 1), 1, 0, false)
	must(t, err)
	require.Len(t, b.Messages, 1)
	require.True(t, h.service.CanSend(ctx, p))
	h.shrink(t, 1)
	require.True(t, h.service.CanSend(ctx, p))
	h.publish(t)
	require.True(t, h.service.Writable(p))
	require.False(t, h.service.CanSend(ctx, p))
	h.k.Group = h.earliestGroup(t, "跨组检查")
	_, p, err = h.service.Pull(ctx, h.cmd("pull", h.app, 1), 1, 0, false)
	must(t, err)
	require.True(t, h.service.CanSend(ctx, p))
	entry := h.window(t).Entries[2]
	h.k.Group = h.earliestGroup(t, "先发现缺失的组")
	must(t, h.store.Missing(ctx, h.k, entry, biz.GapEvicted))
	require.False(t, h.service.CanSend(ctx, p))
}

func pendingStats(t *testing.T, h *harness) {
	ctx := t.Context()
	h.prepare(t)
	for range 5 {
		h.publish(t)
	}
	old := h.k.Group
	h.k.Group = h.earliestGroup(t, "最小窗口")
	small := h.k.Group
	h.k.Group = old
	b := h.pull(t, 3)
	r := receipt(t, b.Messages[1])
	r.Reason = "TRANSIENT"
	h.receive(t, "nack", r)
	h.receive(t, "ack", receipt(t, b.Messages[2]))
	_, stats, _, err := h.service.Stats(ctx, h.cmd("stats", h.app, 1))
	must(t, err)
	require.Equal(t, int32(1), stats.Inflight)
	require.Equal(t, int32(1), stats.Retryable)
	h.shrink(t, 1)
	check := func() {
		for _, row := range []struct {
			key                  string
			missing, outstanding int64
		}{{old, 3, 4}, {small, 4, 5}} {
			h.k.Group = row.key
			_, v, _, err := h.service.Stats(ctx, h.cmd("stats", h.app, 1))
			must(t, err)
			require.Equal(t, row.missing, v.Missing)
			require.Equal(t, row.outstanding, v.Outstanding)
			require.Zero(t, v.Inflight)
			require.Zero(t, v.Retryable)
			require.Zero(t, v.Indexing)
		}
	}
	check()
	must(t, h.store.Sweep(ctx, h.k.Tenant))
	check()
}

func failures(t *testing.T, h *harness) {
	ctx := t.Context()
	h.prepare(t)
	h.publish(t)
	first := h.k.Group
	for _, path := range []string{"maintenance", "acl", "paused_nack"} {
		if path != "maintenance" {
			h.k.Group = h.earliestGroup(t, path)
		}
		var last biz.Delivery
		for n := int32(1); n <= biz.MaxFailures; n++ {
			b := h.pull(t, 1)
			require.Len(t, b.Messages, 1)
			last = b.Messages[0]
			require.Equal(t, n, last.Count)
			if n < biz.MaxFailures {
				r := receipt(t, last)
				r.Reason = "TRANSIENT"
				h.receive(t, "nack", r)
			}
		}
		switch path {
		case "maintenance":
			h.clk.Advance(last.Until.Sub(h.clk.Now()))
			must(t, h.store.Sweep(ctx, h.k.Tenant))
			checkPaused(t, h)
			must(t, h.store.Sweep(ctx, h.k.Tenant))
		case "acl":
			h.clk.Advance(last.Until.Sub(h.clk.Now()))
		case "paused_nack":
			_, err := h.service.Manage(ctx, h.cmd("pause", h.user, 1), biz.Edit{})
			must(t, err)
			r := receipt(t, last)
			r.Reason = "BUSY"
			_, _, err = h.service.Receive(ctx, h.cmd("nack", h.app, 2), 1, []biz.Receipt{r})
			must(t, err)
		}
		if path != "paused_nack" {
			edit := biz.Edit{Mask: []string{"apps"}, Group: biz.Group{Apps: []string{h.app.ID, idgen.NewString()}}}
			_, err := h.service.Manage(ctx, h.cmd("update_group", h.user, 1), edit)
			must(t, err)
		}
		checkPaused(t, h)
		_, err := h.service.Manage(ctx, h.cmd("resume", h.user, 2), biz.Edit{})
		must(t, err)
		b, _, err := h.service.Pull(ctx, h.cmd("pull", h.app, 3), 1, 0, false)
		must(t, err)
		require.Len(t, b.Messages, 1)
		require.Equal(t, int32(biz.MaxFailures+1), b.Messages[0].Count)
	}
	h.k.Group = first
	require.False(t, h.window(t).Group.Paused)
}

func checkPaused(t *testing.T, h *harness) {
	t.Helper()
	st := h.window(t)
	require.True(t, st.Group.Paused)
	require.Equal(t, int64(1), st.Group.Poison)
	require.Equal(t, int32(biz.MaxFailures), st.Leases[1].Failures)
	require.Zero(t, st.Leases[1].Until)
	require.Zero(t, st.Group.Committed)
}
