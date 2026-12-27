package deviceclient

import (
	"context"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/broadcast"
	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

func payload(rev int64) *devicev1.DeviceChangedPayload {
	return &devicev1.DeviceChangedPayload{
		DeviceId: testDevice, ProductId: testProduct, ProductKey: testPK, DeviceName: testDN, Revision: rev, CredentialRevision: 1,
		Change: devicev1.DeviceChangedPayload_CHANGE_SECRET_RESET,
	}
}

func message(t testing.TB, p *devicev1.DeviceChangedPayload) *mq.Message {
	t.Helper()
	body, err := anypb.New(p)
	require.NoError(t, err)
	data, err := proto.Marshal(&eventv1.DomainEvent{
		Id: "e1", TenantId: testTenant, Source: "/iot/device", AggregateType: "device", AggregateId: p.GetDeviceId(),
		AggregateVersion: p.GetRevision(), Payload: body,
	})
	require.NoError(t, err)
	h := nats.Header{}
	h.Set(mq.HeaderType, TypeDeviceChanged)
	h.Set(mq.HeaderTenant, testTenant)
	return &mq.Message{Subject: SubjectDeviceChanged, Header: h, Data: data}
}

func TestChangedHandler(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	e.read(t, testDN)
	c := e.cache
	h := NewChangedHandler(c)
	assert.Equal(t, SubjectDeviceChanged, h.Subject())
	count := 0
	c.opts.OnChange = func(pk, dn string) {
		assert.Equal(t, testPK, pk)
		assert.Equal(t, testDN, dn)
		assert.False(t, c.Cached(pk, dn), "回调必须可重入缓存")
		count++
	}
	invalid := make([]*mq.Message, 0, 9)
	invalid = append(invalid, message(t, payload(0)), message(t, payload(2)), message(t, payload(3)))
	invalid[1].Header.Set(mq.HeaderTenant, "other")
	invalid[2].Header.Set(mq.HeaderType, "invalid")
	for _, alter := range []func(*devicev1.DeviceChangedPayload){
		func(p *devicev1.DeviceChangedPayload) { p.DeviceId = "invalid" },
		func(p *devicev1.DeviceChangedPayload) { p.ProductId = "invalid" },
		func(p *devicev1.DeviceChangedPayload) { p.CredentialRevision = 0 },
		func(p *devicev1.DeviceChangedPayload) { p.DeviceName = "" },
		func(p *devicev1.DeviceChangedPayload) { p.ProductKey = "" },
		func(p *devicev1.DeviceChangedPayload) { p.Change = devicev1.DeviceChangedPayload_CHANGE_UNSPECIFIED },
	} {
		p := payload(2)
		alter(p)
		invalid = append(invalid, message(t, p))
	}
	for _, m := range invalid {
		err := h.Handle(t.Context(), m)
		require.Error(t, err)
		require.NotErrorIs(t, err, broadcast.ErrIgnored)
	}
	assert.True(t, c.Cached(testPK, testDN))
	assert.Zero(t, count)
	require.NoError(t, h.Handle(t.Context(), message(t, payload(2))))
	assert.False(t, c.Cached(testPK, testDN))
	assert.Equal(t, int64(2), e.read(t, testDN).Context.GetRevision())
	h.Reset()
	for _, rev := range []int64{2, 1} {
		require.ErrorIs(t, h.Handle(t.Context(), message(t, payload(rev))), broadcast.ErrIgnored)
	}
	assert.True(t, c.Cached(testPK, testDN))
	assert.Equal(t, 1, count, "相同版本和乱序不重复通知")
}

func TestCreatedAlwaysClearsNegative(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	h := NewChangedHandler(e.cache)
	ctx := t.Context()
	p := payload(9)
	p.Change = devicev1.DeviceChangedPayload_CHANGE_DELETED
	require.NoError(t, h.Handle(ctx, message(t, p)))
	e.resolve = func(context.Context, deviceKey, int64) (*devicev1.DeviceAuthContext, error) {
		return nil, missingDevice()
	}
	_, err := e.cache.AuthContext(ctx, testPK, testDN)
	require.ErrorIs(t, err, missingDevice())
	assert.True(t, e.cache.Cached(testPK, testDN))
	p = payload(1)
	p.Change = devicev1.DeviceChangedPayload_CHANGE_CREATED
	require.NoError(t, h.Handle(ctx, message(t, p)))
	assert.False(t, e.cache.Cached(testPK, testDN))
	require.ErrorIs(t, h.Handle(ctx, message(t, p)), broadcast.ErrIgnored)
	p.DeviceId = otherDevice
	created := message(t, p)
	e.resolve = func(ctx context.Context, _ deviceKey, _ int64) (*devicev1.DeviceAuthContext, error) {
		assert.NoError(t, h.Handle(ctx, created))
		return nil, missingDevice()
	}
	_, err = e.cache.AuthContext(ctx, testPK, testDN)
	require.ErrorIs(t, err, missingDevice())
	assert.False(t, e.cache.Cached(testPK, testDN), "在途未找到结果不得覆盖新建广播")
}

func TestSameNameNewDevice(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	c := e.cache
	k := deviceKey{testPK, testDN}
	assert.True(t, c.observe(k, observation{id: testDevice, revision: 12}))
	e.resolve = func(context.Context, deviceKey, int64) (*devicev1.DeviceAuthContext, error) {
		v := authAt(1)
		v.DeviceId = otherDevice
		return v, nil
	}
	assert.Equal(t, otherDevice, e.read(t, testDN).Context.GetDeviceId())
	assert.Equal(t, int64(1), e.calls.Load())
	assert.True(t, c.Cached(testPK, testDN))
	// 已删除的旧设备的消息迟到，回源主库仍以新设备为准。
	assert.True(t, c.observe(k, observation{id: testDevice, revision: 13}))
	assert.False(t, c.Cached(testPK, testDN))
	assert.Equal(t, otherDevice, e.read(t, testDN).Context.GetDeviceId())
	assert.Equal(t, int64(2), e.calls.Load())
	assert.Zero(t, testutil.ToFloat64(c.metrics.regressions))
}

func TestVersionRace(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name          string
		ahead         int64
		broadcast     int64
		expectedCalls int64
		cached        bool
		regressions   int
	}{
		{"广播先到，第二次确认主库回退", 10, 0, 2, true, 1},
		{"回源期间版本变化后追上", 0, 1, 2, true, 0},
		{"连续三次回源均被广播超过", 0, 3, 3, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newEnv(t)
			c := e.cache
			if tc.ahead > 0 {
				c.observe(deviceKey{testPK, testDN}, observation{id: testDevice, revision: tc.ahead})
			}
			e.resolve = func(_ context.Context, k deviceKey, n int64) (*devicev1.DeviceAuthContext, error) {
				if n <= tc.broadcast {
					c.observe(k, observation{id: testDevice, revision: n + 1})
				}
				return authAt(n), nil
			}
			assert.Equal(t, tc.expectedCalls, e.read(t, testDN).Context.GetRevision())
			assert.Equal(t, tc.expectedCalls, e.calls.Load())
			assert.Equal(t, tc.cached, c.Cached(testPK, testDN))
			assert.InDelta(t, tc.regressions, testutil.ToFloat64(c.metrics.regressions), 0)
		})
	}
}

func TestBroadcastSubscription(t *testing.T) {
	t.Parallel()
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	_, err := NewBroadcast(nil, logger, nil)
	require.Error(t, err)
	url := mqtest.RunServer(t)
	cfg := mq.DefaultConfig()
	cfg.Servers = []string{url}
	conn, err := mq.Connect(t.Context(), cfg, mq.WithLogger(logger))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, conn.Close(context.Background())) })
	pub, err := nats.Connect(url)
	require.NoError(t, err)
	t.Cleanup(pub.Close)
	e := newEnv(t)
	e.read(t, testDN)
	c := e.cache
	var count atomic.Int32
	c.opts.OnChange = func(string, string) { count.Add(1) }
	b, err := NewBroadcast(conn, logger, c, broadcast.WithRegisterer(prometheus.NewRegistry()))
	require.NoError(t, err)
	assert.Equal(t, "device-broadcast", b.Name())
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- b.Run(ctx) }()
	t.Cleanup(func() { cancel(); require.NoError(t, <-done) })
	require.Eventually(t, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.generation > 0
	}, 5*time.Second, time.Millisecond)
	m := message(t, payload(2))
	require.NoError(t, pub.PublishMsg(&nats.Msg{Subject: m.Subject, Header: m.Header, Data: m.Data}))
	require.Eventually(t, func() bool { return count.Load() == 1 }, 5*time.Second, time.Millisecond)
	assert.False(t, c.Cached(testPK, testDN))
}
