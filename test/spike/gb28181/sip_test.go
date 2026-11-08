package gb28181

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/emiago/sipgo/sip"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/clock"
)

const (
	testPlatformID = "34020000002000000001"
	testChannel1   = "34020000001310000001"
	waitFor        = 5 * time.Second
	tick           = 10 * time.Millisecond
)

// fakeMedia 同时实现 MediaServer 与 MediaSender，只记录调用，不收发媒体。
type fakeMedia struct {
	mu        sync.Mutex
	events    []string
	failOpen  error
	failSend  error
	failListn error
	failConn  error
}

func (f *fakeMedia) record(format string, args ...any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = append(f.events, fmt.Sprintf(format, args...))
}

// fail 在锁内读取注入的错误（处理器协程与测试协程并发访问）。
func (f *fakeMedia) fail(get func(*fakeMedia) error) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return get(f)
}

// inject 在锁内修改注入的错误。
func (f *fakeMedia) inject(set func(*fakeMedia)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	set(f)
}

func (f *fakeMedia) has(event string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Contains(f.events, event)
}

func (f *fakeMedia) snapshot() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.events)
}

func (f *fakeMedia) OpenRTPServer(_ context.Context, streamID string, ssrc uint32, mode PlayMode) (int, error) {
	if err := f.fail(func(m *fakeMedia) error { return m.failOpen }); err != nil {
		return 0, err
	}
	f.record("open %s %d %s", streamID, ssrc, mode)
	return 30000, nil
}

func (f *fakeMedia) UpdateSSRC(_ context.Context, streamID string, ssrc uint32) error {
	f.record("update %s %d", streamID, ssrc)
	return nil
}

func (f *fakeMedia) ConnectRTPServer(_ context.Context, streamID, host string, port int) error {
	if err := f.fail(func(m *fakeMedia) error { return m.failConn }); err != nil {
		return err
	}
	f.record("connect %s %s:%d", streamID, host, port)
	return nil
}

func (f *fakeMedia) CloseRTPServer(_ context.Context, streamID string) error {
	f.record("close %s", streamID)
	return nil
}

func (f *fakeMedia) Listen(_ context.Context, channelID, ssrc string) (int, error) {
	if err := f.fail(func(m *fakeMedia) error { return m.failListn }); err != nil {
		return 0, err
	}
	f.record("listen %s %s", channelID, ssrc)
	return 31000, nil
}

func (f *fakeMedia) Send(_ context.Context, channelID, ssrc, host string, port int, udp bool, srcPort int) error {
	if err := f.fail(func(m *fakeMedia) error { return m.failSend }); err != nil {
		return err
	}
	f.record("send %s %s %s:%d udp=%t src=%d", channelID, ssrc, host, port, udp, srcPort)
	return nil
}

func (f *fakeMedia) Stop(_ context.Context, channelID, ssrc string) error {
	f.record("stop %s %s", channelID, ssrc)
	return nil
}

type harness struct {
	platform *Platform
	device   *Device
	pm, dm   *fakeMedia
}

func testChannels(n int) []CatalogItem {
	items := make([]CatalogItem, 0, n)
	for i := range n {
		items = append(items, CatalogItem{
			DeviceID: fmt.Sprintf("340200000013100000%02d", i+1), Name: fmt.Sprintf("测试通道%02d", i+1),
			Manufacturer: "模拟厂商", Model: "SIM-IPC", Address: "测试地址", Status: "ON",
		})
	}
	return items
}

func newHarness(t *testing.T, transport, password string, channels int) *harness {
	t.Helper()
	h := &harness{pm: &fakeMedia{}, dm: &fakeMedia{}}
	p, err := NewPlatform(t.Context(), PlatformConfig{
		ID: testPlatformID, Host: "127.0.0.1", NonceKey: []byte("unit-test-nonce-key"), Media: h.pm,
		MediaIP: "10.0.0.2",
		Passwords: func(id string) (string, bool) {
			return testPassword, id == testDeviceID
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, p.Close()) })
	h.platform = p
	d, err := NewDevice(t.Context(), DeviceConfig{
		ID: testDeviceID, Password: password, ServerID: testPlatformID, ServerRealm: testRealm,
		ServerAddr: p.Addr(), Transport: transport, Host: "127.0.0.1", Channels: testChannels(channels),
		Media: h.dm, MediaIP: "10.0.0.3",
	})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, d.Close()) })
	h.device = d
	return h
}

func TestPlatformDeviceFlow(t *testing.T) {
	t.Parallel()
	for _, transport := range []string{SignalUDP, SignalTCP} {
		t.Run(transport, func(t *testing.T) {
			t.Parallel()
			h := newHarness(t, transport, testPassword, 9)
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()

			require.NoError(t, h.device.Register(ctx))
			dev, ok := h.platform.Device(testDeviceID)
			require.True(t, ok)
			assert.Equal(t, transport, dev.Transport)
			assert.Contains(t, dev.Contact, h.device.Addr())
			stats := h.platform.Stats()
			assert.Equal(t, int64(1), stats.Challenges)
			assert.Equal(t, int64(1), stats.Registrations)

			// 刷新注册沿用同一 Call-ID，平台仍会先质询（nonce 不缓存在设备侧）。
			require.NoError(t, h.device.Register(ctx))
			assert.Equal(t, int64(2), h.platform.Stats().Registrations)

			require.NoError(t, h.device.Keepalive(ctx))
			dev, _ = h.platform.Device(testDeviceID)
			assert.Equal(t, 1, dev.Keepalives)
			assert.False(t, dev.LastKeepalive.IsZero())

			items, err := h.platform.QueryCatalog(ctx, testDeviceID)
			require.NoError(t, err)
			assert.Equal(t, testChannels(9), items)
			if transport == SignalUDP {
				assert.Greater(t, h.platform.Stats().CatalogPages, int64(1), "UDP 下目录必须分片")
			}

			for _, mode := range []PlayMode{PlayUDP, PlayTCPPassive, PlayTCPActive} {
				playAndStop(ctx, t, h, mode)
			}

			require.NoError(t, h.device.Unregister(ctx))
			_, ok = h.platform.Device(testDeviceID)
			assert.False(t, ok)
		})
	}
}

func playAndStop(ctx context.Context, t *testing.T, h *harness, mode PlayMode) {
	t.Helper()
	sess, err := h.platform.Play(ctx, testDeviceID, testChannel1, mode)
	require.NoError(t, err, mode)
	assert.Equal(t, sess.SSRC, sess.Answer.SSRC)
	assert.Equal(t, DirectionSendOnly, sess.Answer.Direction)
	assert.True(t, h.pm.has(fmt.Sprintf("open %s %s %s", sess.StreamID, ssrcDecimal(t, sess.SSRC), mode)))
	switch mode {
	case PlayUDP:
		assert.Equal(t, TransportUDP, sess.Offer.Transport)
		require.Eventually(t, func() bool {
			return h.dm.has(fmt.Sprintf("send %s %s 10.0.0.2:30000 udp=true src=%d", testChannel1, sess.SSRC,
				sess.Answer.Port))
		}, waitFor, tick)
	case PlayTCPPassive:
		assert.Equal(t, SetupPassive, sess.Offer.Setup)
		assert.Equal(t, SetupActive, sess.Answer.Setup)
		assert.Equal(t, discardPort, sess.Answer.Port)
		require.Eventually(t, func() bool {
			return h.dm.has(fmt.Sprintf("send %s %s 10.0.0.2:30000 udp=false src=0", testChannel1, sess.SSRC))
		}, waitFor, tick)
	case PlayTCPActive:
		assert.Equal(t, SetupActive, sess.Offer.Setup)
		assert.Equal(t, SetupPassive, sess.Answer.Setup)
		assert.True(t, h.dm.has(fmt.Sprintf("listen %s %s", testChannel1, sess.SSRC)))
		assert.True(t, h.pm.has(fmt.Sprintf("connect %s 10.0.0.3:31000", sess.StreamID)))
	}
	assert.Len(t, h.platform.Plays(), 1)
	require.NoError(t, sess.Stop(ctx))
	require.NoError(t, sess.Stop(ctx), "重复 Stop 返回第一次的结果")
	assert.True(t, h.pm.has("close "+sess.StreamID))
	require.Eventually(t, func() bool {
		return h.dm.has(fmt.Sprintf("stop %s %s", testChannel1, sess.SSRC)) && h.device.ActiveCalls() == 0
	}, waitFor, tick)
	assert.Empty(t, h.platform.Plays())
}

func ssrcDecimal(t *testing.T, s string) string {
	t.Helper()
	v, err := ParseSSRC(s)
	require.NoError(t, err)
	return fmt.Sprint(v)
}

func TestRegisterWrongPassword(t *testing.T) {
	t.Parallel()
	h := newHarness(t, SignalUDP, "wrong", 1)
	err := h.device.Register(t.Context())
	require.ErrorIs(t, err, ErrUnexpectedStatus)
	assert.Equal(t, int64(1), h.platform.Stats().AuthFailures)
	_, ok := h.platform.Device(testDeviceID)
	assert.False(t, ok)

	// 未注册设备的心跳被拒绝。
	require.ErrorIs(t, h.device.Keepalive(t.Context()), ErrUnexpectedStatus)
	_, err = h.platform.QueryCatalog(t.Context(), testDeviceID)
	require.ErrorIs(t, err, ErrDeviceOffline)
	_, err = h.platform.Play(t.Context(), testDeviceID, testChannel1, PlayUDP)
	require.ErrorIs(t, err, ErrDeviceOffline)
}

func TestPlayFailures(t *testing.T) {
	t.Parallel()
	h := newHarness(t, SignalUDP, testPassword, 1)
	ctx := t.Context()
	require.NoError(t, h.device.Register(ctx))

	_, err := h.platform.Play(ctx, testDeviceID, "bad", PlayUDP)
	require.ErrorIs(t, err, ErrInvalidID)

	// 通道不存在：设备回 404，平台回滚收流端口。
	_, err = h.platform.Play(ctx, testDeviceID, "34020000001310000099", PlayUDP)
	require.Error(t, err)
	require.Eventually(t, func() bool { return len(closes(h.pm)) == 1 }, waitFor, tick)

	// 设备侧监听失败：设备回 488。
	h.dm.inject(func(m *fakeMedia) { m.failListn = errors.New("listen failed") })
	_, err = h.platform.Play(ctx, testDeviceID, testChannel1, PlayTCPActive)
	require.Error(t, err)
	assert.Len(t, closes(h.pm), 2)
	h.dm.inject(func(m *fakeMedia) { m.failListn = nil })

	// 媒体服务连接设备失败：平台发 BYE 并回滚。
	h.pm.inject(func(m *fakeMedia) { m.failConn = errors.New("connection refused") })
	_, err = h.platform.Play(ctx, testDeviceID, testChannel1, PlayTCPActive)
	require.Error(t, err)
	require.Eventually(t, func() bool { return h.device.ActiveCalls() == 0 }, waitFor, tick)
	assert.Len(t, closes(h.pm), 3)
	h.pm.inject(func(m *fakeMedia) { m.failConn = nil })

	// 设备发流失败：设备主动 BYE，平台关闭收流端口。
	h.dm.inject(func(m *fakeMedia) { m.failSend = errors.New("send failed") })
	before := len(closes(h.pm))
	// 设备在 ACK 之后挂断：Play 可能已经返回成功，也可能在收尾前发现挂断而返回 ErrHungUp。
	if _, err := h.platform.Play(ctx, testDeviceID, testChannel1, PlayUDP); err != nil {
		require.ErrorIs(t, err, ErrHungUp)
	}
	require.Eventually(t, func() bool {
		return len(closes(h.pm)) > before && len(h.platform.Plays()) == 0 && h.device.ActiveCalls() == 0
	}, waitFor, tick)
	assert.Equal(t, int64(2), h.device.Stats().MediaErrors, "Listen 失败 + Send 失败")

	// 打开收流端口失败。
	h.pm.inject(func(m *fakeMedia) { m.failOpen = errors.New("no port") })
	_, err = h.platform.Play(ctx, testDeviceID, testChannel1, PlayUDP)
	require.Error(t, err)
}

func closes(f *fakeMedia) []string {
	var out []string
	for _, e := range f.snapshot() {
		if len(e) > 6 && e[:6] == "close " {
			out = append(out, e)
		}
	}
	return out
}

func TestCheckMediaTarget(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		sdp  SDP
		ok   bool
	}{
		{name: "ok", sdp: SDP{Transport: TransportTCP, IP: "10.0.0.3", Port: 31000}, ok: true},
		{name: "udp", sdp: SDP{Transport: TransportUDP, IP: "10.0.0.3", Port: 31000}},
		{name: "port zero", sdp: SDP{Transport: TransportTCP, IP: "10.0.0.3", Port: 0}},
		{name: "unspecified", sdp: SDP{Transport: TransportTCP, IP: "0.0.0.0", Port: 1}},
		{name: "multicast", sdp: SDP{Transport: TransportTCP, IP: "239.0.0.1", Port: 1}},
		{name: "hostname", sdp: SDP{Transport: TransportTCP, IP: "evil.example", Port: 1}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			err := checkMediaTarget(tt.sdp)
			if tt.ok {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, ErrBadAnswer)
		})
	}
}

func TestConfigValidation(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	_, err := NewPlatform(ctx, PlatformConfig{ID: "bad"})
	require.Error(t, err)
	_, err = NewPlatform(ctx, PlatformConfig{ID: testPlatformID, Realm: "1"})
	require.Error(t, err)
	_, err = NewPlatform(ctx, PlatformConfig{ID: testPlatformID})
	require.Error(t, err)

	base := DeviceConfig{
		ID: testDeviceID, ServerID: testPlatformID, ServerRealm: testRealm, ServerAddr: "127.0.0.1:5060",
		Transport: "udp", Host: "127.0.0.1", Media: &fakeMedia{}, MediaIP: "10.0.0.3",
	}
	tests := []struct {
		name   string
		mutate func(*DeviceConfig)
	}{
		{name: "bad id", mutate: func(c *DeviceConfig) { c.ID = "1" }},
		{name: "bad server id", mutate: func(c *DeviceConfig) { c.ServerID = "1" }},
		{name: "bad realm", mutate: func(c *DeviceConfig) { c.ServerRealm = "1" }},
		{name: "bad transport", mutate: func(c *DeviceConfig) { c.Transport = "sctp" }},
		{name: "missing media", mutate: func(c *DeviceConfig) { c.Media = nil }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			cfg := base
			tt.mutate(&cfg)
			_, err := NewDevice(ctx, cfg)
			require.Error(t, err)
		})
	}
}

func TestRegisterExpiresClamp(t *testing.T) {
	t.Parallel()
	h := newHarness(t, SignalUDP, testPassword, 1)
	h.device.cfg.Expires = 999999
	require.NoError(t, h.device.Register(t.Context()))
	dev, ok := h.platform.Device(testDeviceID)
	require.True(t, ok)
	assert.Equal(t, time.Duration(defaultRegisterExpires)*time.Second, dev.ExpiresAt.Sub(dev.RegisteredAt))
}

func TestRunKeepalive(t *testing.T) {
	t.Parallel()
	h := newHarness(t, SignalUDP, testPassword, 1)
	require.NoError(t, h.device.Register(t.Context()))
	clk := clock.NewFake(time.Date(2026, 11, 8, 0, 0, 0, 0, time.UTC))
	h.device.cfg.Clock = clk

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- h.device.RunKeepalive(ctx, 60*time.Second) }()
	require.Eventually(t, func() bool { return clk.Waiters() == 1 }, waitFor, tick)
	for i := 1; i <= 2; i++ {
		clk.Advance(60 * time.Second)
		require.Eventually(t, func() bool { return h.platform.Stats().Keepalives == int64(i) }, waitFor, tick)
	}
	cancel()
	require.ErrorIs(t, <-done, context.Canceled)
}

// TestSpoofedSourceRejected 验证注册后只接受来自注册源地址的 MESSAGE 与 BYE：
// 第三方伪造 From（设备编码）注入心跳或用已知 Call-ID 挂断点播都会得到 403。
func TestSpoofedSourceRejected(t *testing.T) {
	t.Parallel()
	for _, transport := range []string{SignalUDP, SignalTCP} {
		t.Run(transport, func(t *testing.T) {
			t.Parallel()
			h := newHarness(t, transport, testPassword, 1)
			ctx := t.Context()
			require.NoError(t, h.device.Register(ctx))
			spoofer, err := NewDevice(ctx, DeviceConfig{
				ID: testDeviceID, Password: testPassword, ServerID: testPlatformID, ServerRealm: testRealm,
				ServerAddr: h.platform.Addr(), Transport: transport, Host: "127.0.0.1", Media: &fakeMedia{},
				MediaIP: "10.0.0.9",
			})
			require.NoError(t, err)
			t.Cleanup(func() { assert.NoError(t, spoofer.Close()) })

			require.ErrorIs(t, spoofer.Keepalive(ctx), ErrUnexpectedStatus)
			assert.Equal(t, int64(0), h.platform.Stats().Keepalives)
			assert.Equal(t, int64(1), h.platform.Stats().SourceRejects)
			require.NoError(t, h.device.Keepalive(ctx), "真实设备不受影响")

			sess, err := h.platform.Play(ctx, testDeviceID, testChannel1, PlayTCPPassive)
			require.NoError(t, err)
			bye := newRequest(sip.BYE, testDeviceID, testPlatformID, testRealm, h.platform.Addr(), transport)
			cid := sip.CallIDHeader(sess.callID)
			bye.AppendHeader(&cid)
			res, err := spoofer.ep.do(ctx, bye)
			require.NoError(t, err)
			assert.Equal(t, sip.StatusForbidden, res.StatusCode)
			assert.Len(t, h.platform.Plays(), 1, "伪造的 BYE 不得结束点播")
			assert.Equal(t, int64(2), h.platform.Stats().SourceRejects)
			require.NoError(t, sess.Stop(ctx))
		})
	}
}

// TestPlayAnswerSSRCDiffers 验证设备应答的 y= 与邀请不同时，平台以应答为准调用 UpdateSSRC，流 ID 保持不变；
// 应答 SSRC 非法时回滚。
func TestPlayAnswerSSRCDiffers(t *testing.T) {
	t.Parallel()
	h := newHarness(t, SignalUDP, testPassword, 1)
	ctx := t.Context()
	require.NoError(t, h.device.Register(ctx))

	const answered = "0340209876"
	for _, mode := range []PlayMode{PlayUDP, PlayTCPActive} {
		h.device.SetAnswerSSRC(answered)
		sess, err := h.platform.Play(ctx, testDeviceID, testChannel1, mode)
		require.NoError(t, err, mode)
		assert.Equal(t, answered, sess.SSRC)
		assert.NotEqual(t, answered, sess.Offer.SSRC)
		offered, err := ParseSSRC(sess.Offer.SSRC)
		require.NoError(t, err)
		assert.Equal(t, StreamIDFromSSRC(offered), sess.StreamID, "流 ID 沿用邀请时分配的值")
		assert.True(t, h.pm.has(fmt.Sprintf("update %s 340209876", sess.StreamID)), mode)
		if mode == PlayUDP {
			require.Eventually(t, func() bool {
				return h.dm.has(fmt.Sprintf("send %s %s 10.0.0.2:30000 udp=true src=%d", testChannel1, answered,
					sess.Answer.Port))
			}, waitFor, tick)
		} else {
			assert.True(t, h.dm.has(fmt.Sprintf("listen %s %s", testChannel1, answered)))
		}
		require.NoError(t, sess.Stop(ctx))
		require.Eventually(t, func() bool {
			return h.dm.has(fmt.Sprintf("stop %s %s", testChannel1, answered)) && h.device.ActiveCalls() == 0
		}, waitFor, tick)
	}

	// 应答 SSRC 非法：平台发 BYE 并关闭收流端口。
	h.device.SetAnswerSSRC("99999999999")
	before := len(closes(h.pm))
	_, err := h.platform.Play(ctx, testDeviceID, testChannel1, PlayUDP)
	require.ErrorIs(t, err, ErrBadAnswer)
	assert.Len(t, closes(h.pm), before+1)
	require.Eventually(t, func() bool { return h.device.ActiveCalls() == 0 }, waitFor, tick)
	assert.Empty(t, h.platform.Plays())
	h.device.SetAnswerSSRC("")
}
