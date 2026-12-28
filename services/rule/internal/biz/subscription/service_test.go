package subscription_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
	"github.com/linxin2429/Starling/services/rule/internal/testkit/subtest"
)

func harness(n int64) (*subtest.Backend, *biz.Service, *clock.Fake) {
	clk := clock.NewFake(time.Date(2026, 12, 27, 0, 0, 0, 0, time.UTC))
	b, s := subtest.New(clk, n)
	return b, s, clk
}

func TestPublicAccess(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	b, s, _ := harness(4)
	cmd := b.Command("stats")
	for _, a := range []biz.Actor{cmd.Actor, b.User} {
		cmd.Actor = a
		view, stats, now, err := s.Stats(ctx, cmd)
		require.NoError(t, err)
		require.Equal(t, int64(4), stats.Outstanding)
		require.Nil(t, view.Group.Apps)
		require.Equal(t, b.Clock.Now(), now)
	}
	cmd.Actor.Restricted = true
	_, err := s.Read(ctx, cmd.Actor, cmd.Query)
	require.NoError(t, err)
	list := biz.ListQuery{Kind: "groups", Key: cmd.Key, Limit: 2}
	page, err := s.List(ctx, cmd.Actor, list)
	require.NoError(t, err)
	require.Len(t, page.Groups, 2)
	cmd.Actor.ID = idgen.NewString()
	_, err = s.List(ctx, cmd.Actor, list)
	require.ErrorIs(t, err, biz.ErrNotFound)
	_, err = s.Manage(ctx, cmd, biz.Edit{})
	require.ErrorIs(t, err, biz.ErrDenied)
	_, err = s.Read(ctx, b.App, cmd.Query)
	require.ErrorIs(t, err, biz.ErrDenied)
	_, err = s.List(ctx, b.App, list)
	require.ErrorIs(t, err, biz.ErrDenied)
	list.Limit = 0
	_, err = s.List(ctx, b.User, list)
	require.ErrorIs(t, err, biz.ErrInvalid)
	list.Kind, list.Limit = "gaps", 10
	_, err = s.List(ctx, b.User, list)
	require.ErrorIs(t, err, biz.ErrInvalid)
}

func TestLifecycle(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	b, s, _ := harness(0)
	cmd := b.Command("create_subscription")
	st, err := s.Read(ctx, b.User, cmd.Query)
	require.NoError(t, err)
	cmd.Actor = b.User
	cmd.Key.Group, cmd.Key.Subscription = "", ""
	r, err := s.Manage(ctx, cmd, biz.Edit{Sub: st.Sub})
	require.NoError(t, err)
	require.False(t, r.Sub.Enabled)
	require.NotEqual(t, st.Sub.ID, r.Sub.ID)
	cmd.Key.Subscription = r.Sub.ID
	cmd.Method = "enable"
	cmd.Revision = 1
	r, err = s.Manage(ctx, cmd, biz.Edit{})
	require.NoError(t, err)
	require.True(t, r.Sub.Enabled)
	require.True(t, r.Sub.Owner.Epochs.Valid())
	require.Equal(t, int64(2), r.Sub.Revision)
	_, err = s.Manage(ctx, cmd, biz.Edit{})
	require.ErrorIs(t, err, biz.ErrConflict)
	cmd.Revision = r.Sub.Revision
	r, err = s.Manage(ctx, cmd, biz.Edit{})
	require.NoError(t, err)
	require.Equal(t, int64(2), r.Sub.Revision)
	cmd.Method = "delete_subscription"
	_, err = s.Manage(ctx, cmd, biz.Edit{})
	require.ErrorIs(t, err, biz.ErrReferenced)
	cmd.Method = "update_subscription"
	st, err = s.Read(ctx, b.User, cmd.Query)
	require.NoError(t, err)
	edit := biz.Edit{Sub: r.Sub, Mask: []string{"display_name", "retention_duration", "max_messages"}}
	edit.Sub.DisplayName = "温控"
	edit.Sub.Retention = biz.Retention{Duration: time.Hour, Count: 100}
	_, err = s.Manage(ctx, cmd, edit)
	require.ErrorIs(t, err, biz.ErrInvalid)
	cmd.Reason, edit.AcceptLoss = "收缩", true
	_, err = s.Manage(ctx, cmd, edit)
	require.ErrorIs(t, err, biz.ErrConflict)
	prev, err := st.PreviewRetention(edit.Sub.Retention)
	require.NoError(t, err)
	edit.Digest = prev.Digest
	r, err = s.Manage(ctx, cmd, edit)
	require.NoError(t, err)
	require.Equal(t, "温控", r.Sub.DisplayName)
	cmd.Method, cmd.Revision = "disable", r.Sub.Revision
	r, err = s.Manage(ctx, cmd, biz.Edit{})
	require.NoError(t, err)
	require.False(t, r.Sub.Enabled)
	cmd.Method, cmd.Revision = "delete_subscription", r.Sub.Revision
	_, err = s.Manage(ctx, cmd, biz.Edit{})
	require.NoError(t, err)
}

func TestGroupLifecycle(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	b, s, _ := harness(3)
	manage := func(method string, e biz.Edit) (biz.Reply, error) {
		c := b.Command(method)
		c.Actor = b.User
		return s.Manage(ctx, c, e)
	}
	edit := biz.Edit{Group: biz.Group{DisplayName: "导出", Start: "EARLIEST", Apps: []string{b.App.ID}}}
	r, err := manage("create_group", edit)
	require.NoError(t, err)
	require.Equal(t, int64(1), r.View.Group.Revision)
	edit.Mask = []string{"display_name", "apps", "lease_duration", "max_inflight"}
	edit.Group.Lease, edit.Group.Window = 20*time.Second, 7
	edit.Group.Apps = append(edit.Group.Apps, idgen.NewString())
	r, err = manage("update_group", edit)
	require.NoError(t, err)
	require.Equal(t, int64(2), r.View.Group.ACL)
	require.Equal(t, int32(7), r.View.Group.Window)
	_, err = manage("delete_group", biz.Edit{})
	require.ErrorIs(t, err, biz.ErrReferenced)
	for _, method := range []string{"pause", "pause", "resume", "resume", "pause"} {
		r, err = manage(method, biz.Edit{})
		require.NoError(t, err)
		require.Equal(t, method == "pause", r.View.Group.Paused)
	}
	_, _, err = s.Pull(ctx, b.Command("pull"), 1, 0, false)
	require.ErrorIs(t, err, biz.ErrPaused)
	st, err := s.Read(ctx, b.User, b.Command("preview_seek").Query)
	require.NoError(t, err)
	prev, err := st.PreviewSeek(4)
	require.NoError(t, err)
	jump := biz.Seek{Target: 4, Generation: 1, AcceptLoss: true, Reason: "完成导出", Digest: prev.Digest}
	r, err = manage("seek", biz.Edit{Seek: jump})
	require.NoError(t, err)
	require.Equal(t, int64(2), r.View.Group.Generation)
	_, err = manage("delete_group", biz.Edit{})
	require.NoError(t, err)
}

func TestTicket(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	b, s, clk := harness(1)
	cmd := b.Command("issue_ticket")
	require.True(t, cmd.Secret())
	const addr = "127.0.0.1"
	_, err := s.Issue(ctx, cmd, "")
	require.ErrorIs(t, err, biz.ErrInvalid)
	r, err := s.Issue(ctx, cmd, addr)
	require.NoError(t, err)
	require.Equal(t, clk.Now().Add(biz.TicketTTL), r.Expires)
	k := cmd.Key
	k.Tenant = ""
	_, _, err = s.Open(ctx, k, addr, "invalid")
	require.ErrorIs(t, err, biz.ErrTicket)
	token, _ := biz.NewToken()
	_, _, err = s.Open(ctx, k, addr, token)
	require.ErrorIs(t, err, biz.ErrTicket)
	_, _, err = s.Open(ctx, k, "127.0.0.2", r.Ticket)
	require.ErrorIs(t, err, biz.ErrTicket)
	other := k
	other.Group = idgen.NewString()
	_, _, err = s.Open(ctx, other, addr, r.Ticket)
	require.ErrorIs(t, err, biz.ErrTicket)
	ss, p, err := s.Open(ctx, k, addr, r.Ticket)
	require.NoError(t, err)
	require.True(t, p.Current())
	require.Equal(t, int64(1), b.Slots.Load())
	_, _, err = s.Open(ctx, k, addr, r.Ticket)
	require.ErrorIs(t, err, biz.ErrTicket)
	p, err = s.Renew(ctx, ss)
	require.NoError(t, err)
	require.True(t, s.Writable(p))
	cmd = ss.Command("pull")
	batch, p, err := s.Pull(ctx, cmd, 1, 0, true)
	require.NoError(t, err)
	require.Len(t, batch.Messages, 1)
	require.True(t, s.Writable(p))
	clk.Advance(time.Second)
	require.False(t, s.Writable(p))
	b.Denied.Store(true)
	_, err = s.Renew(ctx, ss)
	require.ErrorIs(t, err, biz.ErrDenied)
	require.Equal(t, int64(1), b.Released.Load())
	clk.Advance(biz.SessionTTL)
	_, err = s.Renew(ctx, ss)
	require.ErrorIs(t, err, biz.ErrTicket)
	s.Close(ctx, ss)
	require.Zero(t, b.Slots.Load())
}

func TestPullAndConfirm(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	b, s, clk := harness(20)
	b.Bytes.Store(biz.MaxPayload)
	batch, p, err := s.Pull(ctx, b.Command("pull"), 32, 0, false)
	require.NoError(t, err)
	require.True(t, s.Writable(p))
	require.Len(t, batch.Messages, biz.MaxBatchBytes/biz.MaxPayload)
	require.Zero(t, b.Slots.Load())
	var items []biz.Receipt
	for i := range batch.Messages {
		m := &batch.Messages[i]
		digest, err := biz.TokenDigest(m.Token)
		require.NoError(t, err)
		items = append(items, biz.Receipt{Position: m.Position, Token: digest})
	}
	last := items[len(items)-1]
	items = items[:len(items)-1]
	last.Duration = time.Second
	report, _, err := s.Receive(ctx, b.Command("extend"), 1, []biz.Receipt{last})
	require.NoError(t, err)
	require.Equal(t, "EXTENDED", report.Results[0].Result)
	last.Reason = "BUSY"
	report, _, err = s.Receive(ctx, b.Command("nack"), 1, []biz.Receipt{last})
	require.NoError(t, err)
	require.Equal(t, "REQUEUED", report.Results[0].Result)
	report, _, err = s.Receive(ctx, b.Command("ack"), 1, items)
	require.NoError(t, err)
	require.Equal(t, int64(len(items)), report.Committed)
	require.Equal(t, int64(len(items)+2), b.Results.Load())
	clk.Advance(time.Second)
	batch, _, err = s.Pull(ctx, b.Command("pull"), 0, 0, false)
	require.NoError(t, err)
	require.Equal(t, int32(2), batch.Messages[0].Count)
	require.Equal(t, last.Position, batch.Messages[0].Position)
	require.Zero(t, b.Slots.Load())
}

func TestPullFailures(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	b, s, _ := harness(3)
	cmd := b.Command("pull")
	_, _, err := s.Pull(ctx, cmd, 0, 3*time.Second, false)
	require.ErrorIs(t, err, biz.ErrInvalid)
	invalid := cmd
	invalid.Actor = b.User
	_, _, err = s.Pull(ctx, invalid, 0, 0, false)
	require.ErrorIs(t, err, biz.ErrDenied)
	invalid.Actor = b.App
	invalid.Actor.ID = idgen.NewString()
	_, _, err = s.Pull(ctx, invalid, 0, 0, false)
	require.ErrorIs(t, err, biz.ErrNotFound)
	invalid = cmd
	invalid.Actor.Epochs = biz.Epochs{Grant: 1}
	_, _, err = s.Pull(ctx, invalid, 0, 0, false)
	require.ErrorIs(t, err, biz.ErrDenied)
	invalid = cmd
	invalid.ACL = 9
	_, _, err = s.Pull(ctx, invalid, 0, 0, false)
	require.ErrorIs(t, err, biz.ErrDenied)
	invalid = cmd
	invalid.Generation = 2
	_, _, err = s.Pull(ctx, invalid, 0, 0, false)
	require.ErrorIs(t, err, biz.ErrConflict)
	b.Offline.Store(true)
	_, _, err = s.Pull(ctx, cmd, 0, 0, false)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	b.Offline.Store(false)
	b.Bytes.Store(biz.MaxPayload + 1)
	_, _, err = s.Pull(ctx, cmd, 0, 0, false)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	b.Bytes.Store(0)
	b.Orphan.Store(1)
	batch, _, err := s.Pull(ctx, cmd, 0, 0, false)
	require.NoError(t, err)
	require.Equal(t, "GAP", batch.State)
	require.Equal(t, biz.GapRevoked, batch.Gap.Cause)
	_, err = s.Issue(ctx, b.Command("issue_ticket"), "127.0.0.1")
	require.ErrorIs(t, err, biz.ErrPaused)
	require.Zero(t, b.Slots.Load())
}

func TestDeliveryBoundary(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	b, s, clk := harness(1)
	clk.Advance(3 * time.Hour)
	batch, _, err := s.Pull(ctx, b.Command("pull"), 1, 0, false)
	require.NoError(t, err)
	require.Equal(t, "GAP", batch.State)
	require.Equal(t, biz.GapAge, batch.Gap.Cause)
	b, s, _ = harness(1)
	b.RevokeOnCommit.Store(true)
	batch, _, err = s.Pull(ctx, b.Command("pull"), 1, 0, true)
	require.ErrorIs(t, err, biz.ErrUnknown)
	require.Empty(t, batch.Messages)
	require.Zero(t, b.Slots.Load())
	b, s, _ = harness(0)
	stopped, cancel := context.WithCancel(ctx)
	cancel()
	_, _, err = s.Pull(stopped, b.Command("pull"), 1, time.Second, true)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, b.Slots.Load())
}

func TestTenantRollback(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	b, s, _ := harness(2)
	var closed biz.Gate
	require.False(t, closed.Deliver(b.User.Tenant))
	require.False(t, closed.Publish(b.User.Tenant))
	gate := biz.Gate{Internal: func(tenant string) bool { return tenant == b.User.Tenant }}
	require.True(t, gate.Publish(b.User.Tenant))
	require.False(t, gate.Deliver(b.User.Tenant))
	require.False(t, gate.Publish(idgen.NewString()))
	batch, p, err := s.Pull(ctx, b.Command("pull"), 1, 0, false)
	require.NoError(t, err)
	require.True(t, s.CanSend(ctx, p))
	first := batch.Messages[0]
	token, err := biz.TokenDigest(first.Token)
	require.NoError(t, err)
	items := []biz.Receipt{{Position: first.Position, Token: token}}
	issued, err := s.Issue(ctx, b.Command("issue_ticket"), "127.0.0.1")
	require.NoError(t, err)
	b.ExternalOff.Store(true)
	require.False(t, s.Writable(p))
	require.False(t, s.CanSend(ctx, p))
	k := b.Command("open").Key
	k.Tenant = ""
	_, _, err = s.Open(ctx, k, "127.0.0.1", issued.Ticket)
	require.ErrorIs(t, err, biz.ErrTicket)
	_, err = s.Issue(ctx, b.Command("issue_ticket"), "127.0.0.1")
	require.ErrorIs(t, err, biz.ErrDenied)
	_, _, err = s.Pull(ctx, b.Command("pull"), 1, 0, false)
	require.ErrorIs(t, err, biz.ErrDenied)
	_, _, err = s.Receive(ctx, b.Command("extend"), 1, []biz.Receipt{{Position: 1, Token: token, Duration: time.Second}})
	require.ErrorIs(t, err, biz.ErrDenied)
	b.InternalOff.Store(true)
	report, _, err := s.Receive(ctx, b.Command("ack"), 1, items)
	require.NoError(t, err)
	require.Equal(t, int64(1), report.Committed)
	_, stats, _, err := s.Stats(ctx, b.Command("stats"))
	require.NoError(t, err)
	require.Equal(t, int64(1), stats.Outstanding)
	cmd := b.Command("pause")
	cmd.Actor = b.User
	_, err = s.Manage(ctx, cmd, biz.Edit{})
	require.NoError(t, err)
	cmd.Method = "resume"
	_, err = s.Manage(ctx, cmd, biz.Edit{})
	require.ErrorIs(t, err, biz.ErrDenied)
	cmd.Method = "enable"
	_, err = s.Manage(ctx, cmd, biz.Edit{})
	require.ErrorIs(t, err, biz.ErrDenied)
	require.Zero(t, b.Slots.Load())
}

type operationAuthority struct {
	*subtest.Backend
	denied      string
	unavailable bool
}

func (a *operationAuthority) Check(ctx context.Context, actor biz.Actor, permissions []string) (biz.Permit, error) {
	for _, p := range permissions {
		if p == a.denied {
			return biz.Permit{}, biz.ErrDenied
		}
		if p == "rule:subscriptionGroup:pull" && a.unavailable {
			return biz.Permit{}, biz.ErrUnavailable
		}
	}
	return a.Backend.Check(ctx, actor, permissions)
}

func TestIndependentConsumerPermissions(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	b, _, clk := harness(2)
	auth := &operationAuthority{Backend: b}
	allow := func(string) bool { return true }
	svc := biz.New(b, auth, b, b, clk, nil, biz.Gate{Internal: allow, External: allow})
	batch, permit, err := svc.Pull(ctx, b.Command("pull"), 1, 0, false)
	require.NoError(t, err)
	sum, err := biz.TokenDigest(batch.Messages[0].Token)
	require.NoError(t, err)
	r := biz.Receipt{Position: batch.Messages[0].Position, Token: sum, Duration: time.Second}
	cmd := b.Command("extend")
	cmd.Actor = permit.Actor
	auth.denied = "rule:subscriptionGroup:extend"
	for _, offline := range []bool{true, false} {
		auth.unavailable = offline
		_, _, err = svc.Receive(ctx, cmd, 1, []biz.Receipt{r})
		require.ErrorIs(t, err, biz.ErrDenied)
		require.Zero(t, b.Released.Load())
	}
	auth.denied = "rule:subscriptionGroup:issueTicket"
	_, err = svc.Issue(ctx, b.Command("issue_ticket"), "192.0.2.5")
	require.ErrorIs(t, err, biz.ErrDenied)
	require.Zero(t, b.Released.Load())
	auth.denied = "rule:subscriptionGroup:pull"
	_, _, err = svc.Pull(ctx, b.Command("pull"), 1, 0, false)
	require.ErrorIs(t, err, biz.ErrDenied)
	require.Equal(t, int64(1), b.Released.Load())
}

func TestBeforeWriteChecksCurrentReceipt(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	b, s, _ := harness(1)
	first, prior, err := s.Pull(ctx, b.Command("pull"), 1, 0, false)
	require.NoError(t, err)
	require.True(t, s.CanSend(ctx, prior))
	d := first.Messages[0]
	token, err := biz.TokenDigest(d.Token)
	require.NoError(t, err)
	items := []biz.Receipt{{Position: d.Position, Token: token, Reason: "BUSY"}}
	_, _, err = s.Receive(ctx, b.Command("nack"), 1, items)
	require.NoError(t, err)
	next, current, err := s.Pull(ctx, b.Command("pull"), 1, 0, false)
	require.NoError(t, err)
	require.NotEqual(t, d.Token, next.Messages[0].Token)
	require.True(t, s.Writable(prior))
	require.False(t, s.CanSend(ctx, prior))
	require.True(t, s.CanSend(ctx, current))
}

func TestBeforeWriteChecksShortenedRetention(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	b, s, clk := harness(1)
	clk.Advance(90 * time.Minute)
	_, p, err := s.Pull(ctx, b.Command("pull"), 1, 0, false)
	require.NoError(t, err)
	require.True(t, s.CanSend(ctx, p))
	_, err = b.Commit(ctx, b.Command("update_subscription"), func(st *biz.Snapshot) (biz.Reply, error) {
		st.Sub.Retention.Duration = time.Hour
		return biz.Reply{}, nil
	})
	require.NoError(t, err)
	require.True(t, s.Writable(p))
	require.False(t, s.CanSend(ctx, p))
}
