//go:build integration

package subscription

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
)

// 故意将接收事务排到发布回执事务之前，验证顺序倒置、重复观察及错误凭据均不会消耗新位置。
func checkEarlyObservation(t *testing.T, h *harness) {
	t.Helper()
	ctx := t.Context()
	a := h.action()
	must(t, h.freeze(t, a))
	d, err := h.store.claim(ctx, h.k.Tenant)
	must(t, err)
	require.NotNil(t, d)
	created, err := h.store.Bus.SubCreated(ctx)
	must(t, err)
	d.StreamCreatedNs = created.UnixNano()
	must(t, h.store.locked(ctx, d.key(), d.ID, func(l *locked) error { return h.store.prepare(l, d) }))
	tenant, err := idgen.Parse(a.TenantID)
	must(t, err)
	subscription, err := idgen.Parse(a.DestinationID)
	must(t, err)
	action, err := idgen.Parse(a.ActionID)
	must(t, err)
	ack, err := h.store.Publisher.Publish(ctx, mq.Event{
		Subject: mq.SubSubject(tenant, subscription), Type: mq.CETypeSubscriptionPublished,
		Source: mq.SourceOf("rule"), Tenant: tenant, ID: action, Time: d.EventTime, Data: d.WireCipher,
	})
	must(t, err)
	seq, err := sequence(ack.Sequence)
	must(t, err)
	raw, err := h.store.Bus.SubGet(ctx, mq.SubReference{
		Tenant: tenant, Subscription: subscription, Action: action, Sequence: ack.Sequence, Created: created,
	})
	must(t, err)
	checkWrongIdentity(t, raw)
	seen := func() error { return h.store.observe(ctx, &raw.Message, seq, raw.PublishedAt, d.StreamCreatedNs) }
	must(t, seen())
	must(t, seen())
	require.Equal(t, "WAITING", h.result(t, a).Status)
	require.Zero(t, h.verdict(t, a).IndexSloAt)
	old, err := h.store.Get(ctx, biz.Query{Key: d.key(), Method: "get"})
	must(t, err)
	confirm := func() error {
		return h.store.locked(ctx, d.key(), d.ID, func(l *locked) error { return l.publish(d, seq) })
	}
	must(t, confirm())
	require.Equal(t, "SUCCEEDED", h.result(t, a).Status)
	require.True(t, h.verdict(t, a).IndexSloMet)
	must(t, confirm())
	must(t, seen())
	final, err := h.store.Get(ctx, biz.Query{Key: d.key(), Method: "get"})
	must(t, err)
	require.Equal(t, old.Head.Tail+1, final.Head.Tail)
}

func checkWrongIdentity(t *testing.T, raw *mq.SubRecord) {
	t.Helper()
	msg := &raw.Message
	_, err := parse(msg)
	must(t, err)
	typ := msg.Header[mq.HeaderType]
	msg.Header[mq.HeaderType] = []string{"unknown"}
	_, err = parse(msg)
	require.ErrorIs(t, err, biz.ErrInvalid)
	msg.Header[mq.HeaderType] = typ
	msg.Header[mq.HeaderReplay] = []string{"1"}
	_, err = parse(msg)
	require.ErrorIs(t, err, biz.ErrInvalid)
	delete(msg.Header, mq.HeaderReplay)
	alternate := strings.ToUpper(mq.HeaderID)
	if alternate == mq.HeaderID {
		alternate = strings.ToLower(mq.HeaderID)
	}
	msg.Header[alternate] = msg.Header[mq.HeaderID]
	_, err = parse(msg)
	require.ErrorIs(t, err, biz.ErrInvalid)
	delete(msg.Header, alternate)
	msg.Header["Oversized"] = []string{strings.Repeat("x", maxWire)}
	_, err = parse(msg)
	require.ErrorIs(t, err, biz.ErrInvalid)
	delete(msg.Header, "Oversized")
	_, err = parse(msg)
	must(t, err)
}
