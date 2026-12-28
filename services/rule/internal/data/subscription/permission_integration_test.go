//go:build integration

package subscription

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
)

func independentPermissions(t *testing.T, h *harness) {
	ctx := t.Context()
	h.prepare(t)
	for range 3 {
		h.publish(t)
	}
	issue := func() string {
		ticket, err := h.service.Issue(ctx, h.cmd("issue_ticket", h.app, 1), "192.0.2.9")
		must(t, err)
		return ticket.Ticket
	}
	path := h.k
	path.Tenant = ""
	open := func(token string) biz.Session {
		ss, _, err := h.service.Open(ctx, path, "192.0.2.9", token)
		must(t, err)
		t.Cleanup(func() { h.service.Close(ctx, ss) })
		return ss
	}
	a, b := open(issue()), open(issue())
	batch, _, err := h.service.Pull(ctx, a.Command("pull"), 3, 0, true)
	must(t, err)
	require.Len(t, batch.Messages, 3)
	first := receipt(t, batch.Messages[0])
	spare := issue()
	h.auth.deniedPermission = "rule:subscriptionGroup:extend"
	extend := first
	extend.Duration = time.Second
	_, _, err = h.service.Receive(ctx, b.Command("extend"), 1, []biz.Receipt{extend})
	require.ErrorIs(t, err, biz.ErrDenied)
	require.Equal(t, int64(1), h.receive(t, "ack", first).Committed)
	h.auth.deniedPermission = ""
	open(spare)
	// 签票权单独失效，仍然具有领取和确认权限的原租约继续有效。
	spare = issue()
	h.auth.deniedPermission = "rule:subscriptionGroup:issueTicket"
	_, err = h.service.Renew(ctx, a)
	require.ErrorIs(t, err, biz.ErrDenied)
	require.Equal(t, int64(2), h.receive(t, "ack", receipt(t, batch.Messages[1])).Committed)
	h.auth.deniedPermission = ""
	_, _, err = h.service.Open(ctx, path, "192.0.2.9", spare)
	require.ErrorIs(t, err, biz.ErrTicket)
	// HTTP 不带授权代次。只能释放与活动租约主体和原代次匹配的项，不能误撤其他有效票据。
	spare = issue()
	h.auth.deniedPermission = "rule:subscriptionGroup:pull"
	_, _, err = h.service.Pull(ctx, h.cmd("pull", h.app, 1), 1, 0, false)
	require.ErrorIs(t, err, biz.ErrDenied)
	h.auth.deniedPermission = ""
	open(spare)
	require.Equal(t, "STALE_RECEIPT", h.receive(t, "ack", receipt(t, batch.Messages[2])).Results[0].Result)
	redelivery := h.pull(t, 1)
	require.Len(t, redelivery.Messages, 1)
	require.Equal(t, int64(3), redelivery.Messages[0].Position)
	require.Equal(t, int32(2), redelivery.Messages[0].Count)
}
