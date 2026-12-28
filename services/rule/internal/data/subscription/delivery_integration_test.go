//go:build integration

package subscription

import (
	"context"
	"crypto/rand"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"gorm.io/gorm"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
	wf "github.com/linxin2429/Starling/services/rule/internal/biz/workflow"
)

type workflowCheck struct {
	h       *harness
	denied  bool
	expired bool
}

func (w *workflowCheck) AuthorizeAction(context.Context, string, string) (time.Time, error) {
	if w.expired {
		return w.h.clk.Now(), nil
	}
	if w.denied {
		return time.Time{}, biz.ErrDenied
	}
	return w.h.clk.Now().Add(time.Second), nil
}

func (w *workflowCheck) AuthorizeRead(ctx context.Context, t, a string) (time.Time, error) {
	return w.AuthorizeAction(ctx, t, a)
}

func (h *harness) prepare(t *testing.T) {
	t.Helper()
	key := make([]byte, 32)
	_, err := rand.Read(key)
	must(t, err)
	keys, err := crypto.NewKeyring(1, map[uint32][]byte{1: key})
	must(t, err)
	h.store.Envelope, err = crypto.NewEnvelope(crypto.NewLocalKMS(keys), crypto.NewMemoryDEKStore(),
		h.clk, crypto.DefaultEnvelopeConfig())
	must(t, err)
	cfg := mq.DefaultConfig()
	cfg.Name = "rule-sub-it"
	cfg.Servers = []string{mqtest.StartNATS(t)}
	bus, err := mq.Connect(t.Context(), cfg)
	must(t, err)
	t.Cleanup(func() { require.NoError(t, bus.Close(context.Background())) })
	_, err = bus.JetStream().CreateStream(t.Context(), mq.SubStream(mq.StreamOptions{}))
	must(t, err)
	_, err = bus.JetStream().CreateStream(t.Context(), mq.DLQStream(mq.StreamOptions{}))
	must(t, err)
	h.store.Bus = bus
	h.store.Publisher = mq.NewPublisher(bus, mq.PublisherOptions{Service: "rule"})
	h.store.Actions = &workflowCheck{h: h}
	h.service = biz.New(h.store, h.auth, h.locator, h.store, h.clk, nil, h.store.Gate)
}

func (h *harness) action() wf.Dispatch {
	mid := idgen.NewString()
	return wf.Dispatch{
		Kind: "SUBSCRIPTION", TenantID: h.k.Tenant, ActionID: idgen.NewString(), DispatchID: idgen.NewString(),
		BindingID: idgen.NewString(), BindingRevision: 1, ExecutionID: idgen.NewString(), VersionID: idgen.NewString(),
		DestinationID: h.k.Subscription, TargetRevision: h.sub.Revision, Grant: wf.Grant{
			ID: idgen.NewString(), TenantEpoch: 1, GrantEpoch: 3, PrincipalEpoch: 2,
		},
		EventTime: h.clk.Now(), Deadline: h.clk.Now().Add(time.Minute), SourceKind: "PROPERTY",
		ProductID: h.sub.Sources[0].Product, DeviceID: idgen.NewString(), InputMID: mid, RootMID: mid, CausationMID: mid,
		ContentType: "application/json", Payload: []byte(`{"temperature":23.5}`),
	}
}

func (h *harness) freeze(t *testing.T, a wf.Dispatch) error {
	t.Helper()
	ctx := t.Context()
	must(t, h.store.Prepare(ctx, a.TenantID))
	return h.pools.App.InTx(db.WithTenant(ctx, a.TenantID), func(ctx context.Context) error { return h.store.Freeze(ctx, a) })
}

func (h *harness) tick(t *testing.T) {
	t.Helper()
	did, err := h.store.Tick(t.Context(), h.k.Tenant)
	must(t, err)
	require.True(t, did)
}

func (h *harness) result(t *testing.T, a wf.Dispatch) wf.Result {
	t.Helper()
	r, err := h.store.Result(t.Context(), h.k.Tenant, a.ActionID)
	must(t, err)
	return r
}

func (h *harness) publish(t *testing.T) wf.Dispatch {
	t.Helper()
	a := h.action()
	must(t, h.freeze(t, a))
	require.Equal(t, "WAITING", h.result(t, a).Status)
	h.tick(t)
	require.Equal(t, "WAITING", h.result(t, a).Status)
	h.tick(t)
	require.Equal(t, "SUCCEEDED", h.result(t, a).Status)
	require.Error(t, h.store.Retry(t.Context(), h.k.Tenant, a.ActionID, idgen.NewString()))
	return a
}

func delivery(t *testing.T, h *harness) {
	h.prepare(t)
	t.Run("freeze", func(t *testing.T) { freezeFailures(t, h) })
	t.Run("persistence", func(t *testing.T) { publishReceive(t, h) })
	t.Run("races", func(t *testing.T) { races(t, h) })
	t.Run("missing", func(t *testing.T) { missing(t, h) })
	t.Run("retention", func(t *testing.T) { retention(t, h) })
	t.Run("durable", func(t *testing.T) { durableDelivery(t, h) })
}

func freezeFailures(t *testing.T, h *harness) {
	ctx := t.Context()
	a := h.action()
	require.ErrorIs(t, h.store.Freeze(ctx, a), biz.ErrDenied)
	a.TargetRevision++
	require.ErrorIs(t, h.freeze(t, a), biz.ErrDisabled)
	a = h.action()
	a.Payload = []byte(`{"temperature":24,"undisclosed":1}`)
	require.ErrorIs(t, h.freeze(t, a), biz.ErrInvalid)
	a = h.action()
	must(t, h.freeze(t, a))
	h.auth.denied = h.user.ID
	h.tick(t)
	require.Equal(t, "SKIPPED", h.result(t, a).Status)
	h.auth.denied = ""
	c := h.cmd("enable", h.user, h.sub.Revision+1)
	c.Key.Group = ""
	enabled, err := h.service.Manage(ctx, c, biz.Edit{})
	must(t, err)
	h.sub = enabled.Sub
	a = h.action()
	must(t, h.freeze(t, a))
	h.clk.Advance(time.Minute)
	h.tick(t)
	require.Equal(t, "FAILED", h.result(t, a).Status)
	require.Empty(t, h.result(t, h.action()))
}

func (h *harness) pull(t *testing.T, n int) biz.Batch {
	t.Helper()
	b, p, err := h.service.Pull(t.Context(), h.cmd("pull", h.app, 1), n, 0, false)
	must(t, err)
	require.True(t, h.service.Writable(p))
	return b
}

func receipt(t *testing.T, d biz.Delivery) biz.Receipt {
	t.Helper()
	sum, err := biz.TokenDigest(d.Token)
	must(t, err)
	return biz.Receipt{Position: d.Position, Token: sum}
}

func (h *harness) receive(t *testing.T, method string, items ...biz.Receipt) biz.ReceiptBatch {
	t.Helper()
	r, p, err := h.service.Receive(t.Context(), h.cmd(method, h.app, 1), 1, items)
	must(t, err)
	require.True(t, h.service.Writable(p))
	return r
}

func publishReceive(t *testing.T, h *harness) {
	ctx := t.Context()
	first := h.publish(t)
	h.publish(t)
	h.publish(t)
	c := h.cmd("pull", h.app, 1)
	batch, _, err := h.service.Pull(ctx, c, 0, 0, false)
	must(t, err)
	require.Len(t, batch.Messages, 3)
	require.Equal(t, first.ActionID, batch.Messages[0].MessageID)
	require.Equal(t, first.Payload, batch.Messages[0].Payload)
	_, _, err = h.service.Pull(ctx, c, 0, 0, false)
	require.ErrorIs(t, err, biz.ErrConflict)
	a := receipt(t, batch.Messages[0])
	b := receipt(t, batch.Messages[1])
	n := receipt(t, batch.Messages[2])
	require.Zero(t, h.receive(t, "ack", b).Committed)
	require.Equal(t, "ALREADY_ACKED", h.receive(t, "ack", b).Results[0].Result)
	require.Equal(t, int64(2), h.receive(t, "ack", a).Committed)
	require.Equal(t, "ALREADY_ACKED", h.receive(t, "ack", a).Results[0].Result)
	n.Reason = "BUSY"
	n.Duration = 10 * time.Second
	require.Equal(t, "REQUEUED", h.receive(t, "nack", n).Results[0].Result)
	require.Empty(t, h.pull(t, 1).Messages)
	h.clk.Advance(10 * time.Second)
	redelivery := h.pull(t, 1).Messages[0]
	require.Equal(t, int32(2), redelivery.Count)
	n.Reason, n.Duration = "", 0
	require.Equal(t, "STALE_RECEIPT", h.receive(t, "ack", n).Results[0].Result)
	current := receipt(t, redelivery)
	current.Duration = time.Second
	require.Equal(t, "EXTENDED", h.receive(t, "extend", current).Results[0].Result)
	current.Duration = 0
	require.Equal(t, int64(3), h.receive(t, "ack", current).Committed)
}

func races(t *testing.T, h *harness) {
	h.publish(t)
	var g errgroup.Group
	results := make([]biz.Batch, 2)
	for i := range results {
		g.Go(func() error {
			b, _, err := h.service.Pull(t.Context(), h.cmd("pull", h.app, 1), 1, 0, false)
			results[i] = b
			return err
		})
	}
	must(t, g.Wait())
	msgs := slices.Concat(results[0].Messages, results[1].Messages)
	require.Len(t, msgs, 1)
	require.Equal(t, int64(4), h.receive(t, "ack", receipt(t, msgs[0])).Committed)
}

func missing(t *testing.T, h *harness) {
	ctx := t.Context()
	h.publish(t)
	h.publish(t)
	h.publish(t)
	st, err := h.store.Get(ctx, biz.Query{Key: h.k, Method: "pull"})
	must(t, err)
	stream, err := h.store.Bus.JetStream().Stream(ctx, mq.StreamSub)
	must(t, err)
	for _, i := range []int64{5, 7, 6} {
		e := st.Entries[i]
		must(t, stream.DeleteMsg(ctx, uint64(e.Sequence)))
		got, err := h.store.Resolve(ctx, h.k, e, true)
		must(t, err)
		require.Equal(t, biz.GapEvicted, got.Cause)
		must(t, h.store.Missing(ctx, h.k, e, got.Cause))
	}
	b := h.pull(t, 1)
	require.Equal(t, "GAP", b.State)
	require.Equal(t, biz.Span{From: 5, Through: 7}, b.Gap.Span)
	view, stats, _, err := h.service.Stats(ctx, h.cmd("stats", h.app, 0))
	must(t, err)
	require.Equal(t, int64(3), stats.Missing)
	require.Equal(t, int64(4), view.Group.Committed)
	gaps, err := h.service.List(ctx, h.user, biz.ListQuery{
		Key: h.k, Kind: "gaps", Limit: 51,
		Start: h.clk.Now().Add(-time.Hour), End: h.clk.Now().Add(time.Hour),
	})
	must(t, err)
	require.NotEmpty(t, gaps.Gaps)
}

func retention(t *testing.T, h *harness) {
	ctx := t.Context()
	h.publish(t)
	h.publish(t)
	c := h.cmd("update_subscription", h.user, h.sub.Revision)
	c.Key.Group = ""
	r := biz.Retention{Duration: time.Hour, Count: 1}
	st, err := h.store.Get(ctx, biz.Query{Key: c.Key, Method: "preview_retention", Retention: r})
	must(t, err)
	preview, err := st.PreviewRetention(r)
	must(t, err)
	require.Equal(t, int64(8), preview.Through)
	c.Reason = "缩短内容保留"
	edit := biz.Edit{
		Sub: biz.Subscription{Retention: r}, Mask: []string{"retention_duration", "max_messages"},
		Digest: preview.Digest, AcceptLoss: true,
	}
	out, err := h.service.Manage(ctx, c, edit)
	must(t, err)
	h.sub = out.Sub
	st, err = h.store.Get(ctx, biz.Query{Key: h.k, Method: "preview_seek"})
	must(t, err)
	seek, err := st.PreviewSeek(9)
	must(t, err)
	_, err = h.service.Manage(ctx, h.cmd("seek", h.user, 1), biz.Edit{Seek: biz.Seek{
		Target: 9, Generation: 1,
		Digest: seek.Digest, GapID: st.CurrentGap().ID, AcceptLoss: true, Reason: "跳过确认损失的内容",
	}})
	must(t, err)
	_, err = h.service.Manage(ctx, h.cmd("resume", h.user, 2), biz.Edit{})
	must(t, err)
	b, _, err := h.service.Pull(ctx, h.cmd("pull", h.app, 3), 1, 0, false)
	must(t, err)
	require.Len(t, b.Messages, 1)
	require.Equal(t, int64(2), b.Generation)
	require.Equal(t, int64(9), b.Messages[0].Position)
	err = h.store.tx(ctx, h.k.Tenant, false, func(_ context.Context, tx *gorm.DB) error {
		var count int
		err := tx.Raw(`SELECT count(1) FROM rule_sub_dispatch WHERE tenant_id=? AND wire_cipher IS NOT NULL`,
			h.k.Tenant).Scan(&count).Error
		require.Zero(t, count)
		return err
	})
	must(t, err)
}

func durableDelivery(t *testing.T, h *harness) {
	ctx, cancel := context.WithCancel(t.Context())
	c, err := h.store.Consumer()
	must(t, err)
	var g errgroup.Group
	g.Go(func() error { return c.Run(ctx) })
	defer func() { cancel(); require.NoError(t, g.Wait()) }()
	select {
	case <-c.Ready():
	case <-clock.Real().After(10 * time.Second):
		t.Fatal("索引接收者未就绪")
	}
	a := h.action()
	must(t, h.freeze(t, a))
	h.tick(t)
	require.Eventually(t, func() bool {
		r, err := h.store.Result(ctx, h.k.Tenant, a.ActionID)
		return err == nil && r.Status == "SUCCEEDED"
	}, 10*time.Second, 10*time.Millisecond)
}
