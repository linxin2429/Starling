//go:build integration

package subscription

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/linxin2429/Starling/pkg/idgen"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
)

func checkIndependentGroups(t *testing.T, h *harness) {
	t.Helper()
	ctx := t.Context()
	old := h.k.Group
	h.k.Group = ""
	groups := make([]string, 0, 2)
	for _, name := range []string{"财务", "客服"} {
		group := biz.Group{DisplayName: name, Start: "LATEST", Window: 3, Apps: []string{h.app.ID}}
		out, err := h.service.Manage(ctx, h.cmd("create_group", h.user, 0), biz.Edit{Group: group})
		must(t, err)
		groups = append(groups, out.View.Group.ID)
	}
	page, err := h.service.List(ctx, h.user, biz.ListQuery{Kind: "groups", Key: h.k, State: "ACTIVE", Limit: 8})
	must(t, err)
	require.Equal(t, int32(2), page.Total)
	gaps, err := h.service.List(ctx, h.user, biz.ListQuery{Kind: "groups", Key: h.k, State: "GAP", Limit: 8})
	must(t, err)
	require.Len(t, gaps.Groups, 1)
	require.Equal(t, old, gaps.Groups[0].Group.ID)

	a := h.publish(t)
	get := func(group string) biz.Delivery {
		h.k.Group = group
		batch := h.pull(t, 1)
		require.Len(t, batch.Messages, 1)
		return batch.Messages[0]
	}
	first := get(groups[0])
	second := get(groups[1])
	require.Equal(t, a.ActionID, first.MessageID)
	require.Equal(t, a.ActionID, second.MessageID)
	require.NotEqual(t, first.Token, second.Token)
	invalid := h.receive(t, "ack", receipt(t, first))
	require.Equal(t, "STALE_RECEIPT", invalid.Results[0].Result)
	require.Equal(t, second.Position, h.receive(t, "ack", receipt(t, second)).Committed)

	h.k.Group = groups[0]
	view, stats, _, err := h.service.Stats(ctx, h.cmd("stats", h.app, 0))
	must(t, err)
	require.Equal(t, int64(1), stats.Outstanding)
	require.Equal(t, first.Position-1, view.Group.Committed)
	apps := []string{h.app.ID, idgen.NewString()}
	_, err = h.service.Manage(ctx, h.cmd("update_group", h.user, 1),
		biz.Edit{Mask: []string{"apps"}, Group: biz.Group{Apps: apps}})
	must(t, err)
	_, _, err = h.service.Pull(ctx, h.cmd("pull", h.app, 1), 1, 0, false)
	require.ErrorIs(t, err, biz.ErrConflict)
	renewed, _, err := h.service.Pull(ctx, h.cmd("pull", h.app, 2), 1, 0, false)
	must(t, err)
	require.Len(t, renewed.Messages, 1)
	require.Equal(t, first.MessageID, renewed.Messages[0].MessageID)
	require.Equal(t, int32(2), renewed.Messages[0].Count)
	require.NotEqual(t, first.Token, renewed.Messages[0].Token)
	reply, _, err := h.service.Receive(ctx, h.cmd("ack", h.app, 2), 1, []biz.Receipt{receipt(t, first)})
	must(t, err)
	require.Equal(t, "STALE_RECEIPT", reply.Results[0].Result)
	h.k.Group = groups[1]
}

func checkEpochChange(t *testing.T, h *harness) {
	t.Helper()
	ctx := t.Context()
	old := h.publish(t)
	pending := h.action()
	must(t, h.freeze(t, pending))
	group := h.k.Group
	h.k.Group = ""
	r, err := h.service.Manage(ctx, h.cmd("disable", h.user, h.sub.Revision), biz.Edit{})
	must(t, err)
	before := h.store.Epoch
	h.store.Epoch = "after-restore"
	_, err = h.service.Manage(ctx, h.cmd("enable", h.user, r.Sub.Revision), biz.Edit{})
	require.ErrorIs(t, err, biz.ErrConflict)
	h.clk.Advance(time.Minute)
	h.tick(t)
	require.Equal(t, "FAILED", h.result(t, pending).Status)
	enabled, err := h.service.Manage(ctx, h.cmd("enable", h.user, r.Sub.Revision), biz.Edit{})
	must(t, err)
	h.sub = enabled.Sub
	fresh := h.publish(t)
	h.k.Group = group
	st, err := h.store.Get(ctx, biz.Query{Key: h.k, Method: "pull"})
	must(t, err)
	prior := st.Entries[st.Head.Tail-1]
	require.Equal(t, old.ActionID, prior.Action)
	require.Equal(t, before, prior.StreamEpoch)
	_, err = h.store.Resolve(ctx, h.k, prior, true)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	current := st.Entries[st.Head.Tail]
	require.Equal(t, fresh.ActionID, current.Action)
	require.Equal(t, h.store.Epoch, current.StreamEpoch)
	_, err = h.store.Resolve(ctx, h.k, current, true)
	must(t, err)
}

func slots(t *testing.T, h *harness) {
	t.Helper()
	ctx := t.Context()
	until := h.clk.Now().Add(time.Minute)
	key := h.k
	var id string
	for range 8 {
		slot, err := h.store.Acquire(ctx, key, h.app, "pull", until)
		must(t, err)
		id = slot
	}
	_, err := h.store.Acquire(ctx, key, h.app, "pull", until)
	require.ErrorIs(t, err, biz.ErrQuota)
	session, err := h.store.Acquire(ctx, key, h.app, "session", until)
	must(t, err)
	foreign := key
	foreign.Group = idgen.NewString()
	must(t, h.store.Return(ctx, foreign, id))
	_, err = h.store.Acquire(ctx, key, h.app, "pull", until)
	require.ErrorIs(t, err, biz.ErrQuota)
	must(t, h.store.Return(ctx, key, session))
	must(t, h.store.Return(ctx, key, id))
	_, err = h.store.Acquire(ctx, key, h.app, "pull", until)
	must(t, err)
	h.clk.Advance(time.Minute)
	_, err = h.store.Acquire(ctx, key, h.app, "pull", until)
	require.ErrorIs(t, err, biz.ErrInvalid)
	_, err = h.store.Acquire(ctx, key, h.app, "pull", until.Add(time.Second))
	must(t, err)
	_, err = h.store.Acquire(ctx, key, h.user, "pull", until.Add(time.Second))
	require.ErrorIs(t, err, biz.ErrDenied)
}

// 同一票据并发兑换，缓存被篡改或恢复时，最终资格始终由 PG 裁决。
func ticketRace(t *testing.T, h *harness) {
	t.Helper()
	ctx := t.Context()
	const ip = "192.0.2.1"
	reply, err := h.service.Issue(ctx, h.cmd("issue_ticket", h.app, 1), ip)
	must(t, err)
	sum, err := biz.TokenDigest(reply.Ticket)
	must(t, err)
	cacheKey := locatorKey(sum)
	kv := h.locator.Client
	location, err := kv.Get(ctx, cacheKey).Result()
	must(t, err)
	path := h.k
	path.Tenant = ""
	for _, bad := range []string{
		"invalid", h.k.Tenant + "|" + idgen.NewString(), idgen.NewString() + "|" + idgen.NewString(),
	} {
		must(t, kv.Set(ctx, cacheKey, bad, biz.TicketTTL).Err())
		_, _, err = h.service.Open(ctx, path, ip, reply.Ticket)
		require.ErrorIs(t, err, biz.ErrTicket)
	}
	must(t, kv.Del(ctx, cacheKey).Err())
	_, _, err = h.service.Open(ctx, path, ip, reply.Ticket)
	require.ErrorIs(t, err, biz.ErrTicket)
	must(t, kv.Set(ctx, cacheKey, location, biz.TicketTTL).Err())
	type result struct {
		session biz.Session
		err     error
	}
	var group errgroup.Group
	var results [2]result
	for i := range results {
		group.Go(func() error {
			r := &results[i]
			r.session, _, r.err = h.service.Open(ctx, path, ip, reply.Ticket)
			return nil
		})
	}
	must(t, group.Wait())
	granted := 0
	for i := range results {
		r := &results[i]
		if r.err != nil {
			require.ErrorIs(t, r.err, biz.ErrTicket)
			continue
		}
		granted++
		h.service.Close(ctx, r.session)
	}
	require.Equal(t, 1, granted)
	must(t, kv.Set(ctx, cacheKey, location, biz.TicketTTL).Err())
	_, _, err = h.service.Open(ctx, path, ip, reply.Ticket)
	require.ErrorIs(t, err, biz.ErrTicket)
}
