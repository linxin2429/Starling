package downlink

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

type endpoint struct {
	session biz.Session
	closing biz.Reason
	denied  bool
	receipt biz.Receipt
	calls   int
	limited bool
	filter  string
	got     *biz.Outbound
	onWrite func()
}

func (p *endpoint) Session() biz.Session { return p.session }
func (p *endpoint) Closing() biz.Reason  { return p.closing }
func (p *endpoint) CanSubscribe(filter string) bool {
	p.filter = filter
	return !p.denied
}

func (p *endpoint) Deliver(m *biz.Outbound, limited bool) biz.Receipt {
	p.calls++
	p.limited, p.got = limited, m
	if p.onWrite != nil {
		p.onWrite()
	}
	return p.receipt
}

type routes struct {
	current          Target
	found            map[string]Target
	matched          []string
	name, connection string
	key              biz.Key
}

func (r *routes) Current(k biz.Key) Target {
	r.key = k
	return r.current
}

func (r *routes) Connection(id string) Target {
	r.connection = id
	return r.found[id]
}

func (r *routes) Subscribers(name string) []string {
	r.name = name
	return r.matched
}

func fixture() (*clock.Fake, *endpoint, *Message) {
	c := clock.NewFake(time.Unix(1_900_000_000, 0))
	p := &endpoint{session: biz.Session{
		Device: biz.Device{
			Key:      biz.Key{ProductKey: "Star1234", DeviceName: "sensor1"},
			TenantID: idgen.New(), DeviceID: idgen.New(),
		},
		Epoch: 3,
	}, receipt: biz.Receipt{Result: biz.Written}}
	m := &Message{
		TenantID: p.session.TenantID, DeviceID: p.session.DeviceID, Key: p.session.Key,
		Packet: biz.Outbound{
			MID: idgen.New(), Topic: "/sys/Star1234/sensor1/thing/property/set", QoS: 1,
			Expires: c.Now().Add(time.Second),
		},
	}
	return c, p, m
}

func TestUnicastRejections(t *testing.T) {
	t.Parallel()
	missing := Outcome{Receipt: biz.Receipt{Result: biz.NoSession}}
	mismatch := Outcome{Receipt: missing.Receipt, Mismatch: true}
	expired := Outcome{Receipt: biz.Receipt{Result: biz.Expired}}
	failure := func(detail string) Outcome {
		return Outcome{Receipt: biz.Receipt{Result: biz.DeliveryError, Detail: detail}}
	}
	for _, tc := range []struct {
		name   string
		change func(*endpoint, *Message)
		want   Outcome
	}{
		{"expired_before_identity_check", func(_ *endpoint, m *Message) {
			m.Packet.Expires = m.Packet.Expires.Add(-time.Second)
			m.DeviceID = idgen.New()
		}, expired},
		{"gateway", func(_ *endpoint, m *Message) { m.ViaGateway = true }, missing},
		{"pending", func(p *endpoint, _ *Message) { p.session.Epoch = 0 }, missing},
		{"wrong_key", func(p *endpoint, _ *Message) { p.session.DeviceName = "sensor2" }, missing},
		{"taken_over", func(p *endpoint, _ *Message) { p.closing = biz.SessionTakenOver }, missing},
		{"closed", func(p *endpoint, _ *Message) { p.closing = biz.Disconnect }, missing},
		{"wrong_tenant", func(p *endpoint, _ *Message) { p.session.TenantID = idgen.New() }, mismatch},
		{"recreated_while_draining", func(p *endpoint, _ *Message) {
			p.session.DeviceID = idgen.New()
			p.closing = biz.NodeDrain
		}, mismatch},
		{"draining_before_acl", func(p *endpoint, _ *Message) {
			p.closing = biz.NodeDrain
			p.denied = true
		}, failure("node_draining")},
		{"acl", func(p *endpoint, _ *Message) { p.denied = true }, failure("topic_not_allowed")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, p, m := fixture()
			tc.change(p, m)
			d := Dispatcher{Sessions: &routes{current: p}, Clock: c}
			assert.Equal(t, tc.want, d.Deliver(t.Context(), m))
			assert.Zero(t, p.calls)
		})
	}

	c, _, m := fixture()
	r := &routes{}
	d := Dispatcher{Sessions: r, Clock: c}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	assert.Equal(t, failure("publish_failed"), d.Deliver(ctx, m))
	assert.Empty(t, r.key)
	assert.Equal(t, missing, d.Deliver(t.Context(), m))
	assert.Equal(t, m.Key, r.key)
}

func TestUnicastPreservesConnectionReceipt(t *testing.T) {
	t.Parallel()
	for _, receipt := range []biz.Receipt{
		{Result: biz.NotSubscribed},
		{Result: biz.DeliveryError, Detail: "request_invalid"},
		{Result: biz.Limited},
		{Result: biz.DeliveryError, Detail: "publish_failed"},
		{Result: biz.DeliveryError, Detail: "send_quota_exhausted"},
		{Result: biz.Written},
		{Result: biz.Written, Detail: "qos0_or_downgraded"},
		// 会话可能在 ACL 检查后才进入关闭状态，以连接锁内的判定为准。
		{Result: biz.NoSession},
		{Result: biz.DeliveryError, Detail: "node_draining"},
	} {
		t.Run(receipt.Result+"_"+receipt.Detail, func(t *testing.T) {
			c, p, m := fixture()
			p.receipt = receipt
			r := &routes{current: p}
			d := Dispatcher{Sessions: r, Clock: c}
			require.Equal(t, Outcome{Receipt: receipt}, d.Deliver(t.Context(), m))
			assert.Equal(t, m.Key, r.key)
			assert.Empty(t, r.connection)
			assert.Equal(t, m.Packet.Topic, p.filter)
			assert.True(t, p.limited)
			assert.Same(t, &m.Packet, p.got)
			assert.Equal(t, 1, p.calls)
		})
	}
}

func TestAdmittedWriteMayReturnAfterExpiry(t *testing.T) {
	t.Parallel()
	c, p, m := fixture()
	d := Dispatcher{Sessions: &routes{current: p}, Clock: c}
	p.onWrite = func() {
		c.Advance(m.Packet.Expires.Sub(c.Now()) + time.Second)
	}
	// 已写出的回执不能因返回迟到改报 EXPIRED。之后到达的同一请求才拒绝准入。
	require.Equal(t, biz.Written, d.Deliver(t.Context(), m).Result)
	require.True(t, c.Now().After(m.Packet.Expires))
	require.Equal(t, biz.Expired, d.Deliver(t.Context(), m).Result)
	require.Equal(t, 1, p.calls)
}

func TestReplyStaysOnOriginalConnection(t *testing.T) {
	t.Parallel()
	c, p, m := fixture()
	m.ConnectionID = p.session.ConnectionID()
	m.Packet.MID, m.Packet.QoS = uuid.Nil, 0
	r := &routes{current: p, found: map[string]Target{}}
	d := Dispatcher{Sessions: r, Clock: c}
	require.Equal(t, biz.NoSession, d.Deliver(t.Context(), m).Result)
	require.Equal(t, m.ConnectionID, r.connection)
	assert.Empty(t, r.key)
	r.found[m.ConnectionID] = p
	p.session.Epoch++
	require.Equal(t, biz.NoSession, d.Deliver(t.Context(), m).Result)
	require.Zero(t, p.calls)
	p.session.Epoch--
	require.Equal(t, biz.Written, d.Deliver(t.Context(), m).Result)
	assert.False(t, p.limited)
	assert.Equal(t, 1, p.calls)
}

func fanout(size int) (*clock.Fake, *routes, []*endpoint, *Message) {
	c, p, m := fixture()
	m.DeviceID, m.Packet.MID = uuid.Nil, uuid.Nil
	m.Key.DeviceName = ""
	m.Packet.Topic = "/broadcast/Star1234/updates"
	r := &routes{found: map[string]Target{}}
	peers := make([]*endpoint, size)
	for i := range size {
		q := *p
		q.session.DeviceName = "sensor" + strconv.Itoa(i)
		q.session.DeviceID = idgen.New()
		id := q.session.ConnectionID()
		r.found[id] = &q
		r.matched = append(r.matched, id)
		peers[i] = &q
	}
	return c, r, peers, m
}

func TestBroadcastCountsOnlySuccessfulWrites(t *testing.T) {
	t.Parallel()
	c, r, peers, m := fanout(11)
	r.matched = append(r.matched, "gone")
	peers[1].session.TenantID = idgen.New()
	peers[2].session.ProductKey = "Beta1234"
	peers[3].session.Epoch++
	peers[4].closing = biz.NodeDrain
	peers[5].denied = true
	peers[6].receipt = biz.Receipt{Result: biz.Limited}
	peers[7].receipt = biz.Receipt{Result: biz.DeliveryError, Detail: "request_invalid"}
	peers[8].receipt = biz.Receipt{Result: biz.DeliveryError, Detail: "publish_failed"}
	peers[9].receipt = biz.Receipt{Result: biz.NotSubscribed}
	peers[10].receipt = biz.Receipt{Result: biz.Written, Detail: "qos0_or_downgraded"}
	d := Dispatcher{Sessions: r, Subscribers: r, Clock: c}
	want := Outcome{Receipt: biz.Receipt{Result: biz.Written, Recipients: 2}, Skipped: 10}
	assert.Equal(t, want, d.Deliver(t.Context(), m))
	assert.Equal(t, m.Packet.Topic, r.name)
	for i, p := range peers {
		assert.False(t, p.limited)
		if i >= 1 && i <= 5 {
			assert.Zero(t, p.calls)
		} else {
			assert.Equal(t, 1, p.calls)
			assert.Same(t, &m.Packet, p.got)
		}
	}
	r.matched = nil
	assert.Equal(t, Outcome{Receipt: biz.Receipt{Result: biz.Written}}, d.Deliver(t.Context(), m))
}

func TestBroadcastStopsMidFanout(t *testing.T) {
	t.Parallel()
	for _, abort := range []string{"expired", "canceled"} {
		t.Run(abort, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			c, r, peers, m := fanout(5)
			peers[0].onWrite = func() {
				if abort == "expired" {
					c.Advance(time.Second)
				} else {
					cancel()
				}
			}
			d := Dispatcher{Sessions: r, Subscribers: r, Clock: c}
			want := Outcome{Receipt: biz.Receipt{Result: biz.Written, Recipients: 1}, Skipped: 4}
			require.Equal(t, want, d.Deliver(ctx, m))
			assert.Equal(t, 1, peers[0].calls)
			for _, p := range peers[1:] {
				assert.Zero(t, p.calls)
			}
		})
	}
}
