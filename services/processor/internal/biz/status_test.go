package biz

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
)

func lifecycle(p Product, kind Kind, reason string) Envelope {
	e := sampleEnv(p, "", "")
	e.Kind, e.Reason, e.Topic, e.Bytes = kind, reason, "", []byte("disconnect")
	return e
}

func TestStatusAndDelivery(t *testing.T) {
	t.Parallel()
	h := newFixture(t)
	e := lifecycle(h.p, Connect, "")
	e.Epoch = 1
	login := lifecycle(h.p, SubLogin, "")
	later := login
	later.Epoch++
	delivery := lifecycle(h.p, Delivered, "")
	delivery.DownlinkMID = idgen.New().String()
	h.cancelErr = ErrProcessing
	require.Equal(t, []Result{{Label: "ok"}, {Label: "ok"}, {Label: "ok"}, {Label: "ok"}}, h.run(t, e, login, later, delivery))
	require.Empty(t, h.resolved)
	require.Len(t, h.events, 4)
	require.Len(t, h.live, 3)
	require.True(t, h.live[0].State.Online)
	require.Equal(t, "connect", h.live[0].State.Reason)
	require.Equal(t, delivery.DownlinkMID, h.events[3].Delivery.CommandMID)
	require.ElementsMatch(t, []DebounceRef{
		{TenantID: e.TenantID, DeviceID: e.DeviceID, Version: 0},
		{TenantID: login.TenantID, DeviceID: login.DeviceID, Version: login.Epoch},
	}, h.cancel)
	require.Equal(t, 1, h.canceled)
	e.Simulated = true
	require.Equal(t, "forbidden", h.run(t, e)[0].Label)
	e.Retry, e.Simulated = true, false
	res := h.run(t, e)[0]
	require.ErrorIs(t, res.Err, ErrEnvelopeInvalid)
	require.True(t, Permanent(res.Err))
	require.Empty(t, h.traces)
	require.Len(t, h.events, 4)
}

func TestDisconnectReasons(t *testing.T) {
	t.Parallel()
	for _, reason := range []string{
		"disconnect", "keepalive_timeout", "connection_lost", "uplink_unavailable",
		"protocol_error", "node_drain", "node_down", "unknown",
	} {
		h := newFixture(t)
		e := lifecycle(h.p, Disconnect, reason)
		h.status = []ScheduleOutcome{Scheduled}
		require.NoError(t, h.run(t, e)[0].Err)
		require.Len(t, h.timers, 1, reason)
		require.Empty(t, h.events)
		require.Equal(t, e.ReceiveTime.Add(5*time.Second), h.timers[0].FireTime)
		require.Equal(t, e.Bytes, h.timers[0].Payload)
	}
	for _, reason := range []string{
		"session_taken_over", "kicked", "credential_reset", "disabled", "deleted",
		"tenant_suspended", "certificate_revoked", "rate_limited",
	} {
		h := newFixture(t)
		e := lifecycle(h.p, Disconnect, reason)
		require.NoError(t, h.run(t, e)[0].Err)
		require.Empty(t, h.resolved)
		require.Empty(t, h.timers)
		require.Equal(t, reason, h.events[0].State.Reason)
		require.False(t, h.events[0].State.Online)
	}
	h := newFixture(t)
	h.status = []ScheduleOutcome{Scheduled}
	a, b := lifecycle(h.p, SubLogout, "gateway_offline"), lifecycle(h.p, SubLogout, "other")
	h.run(t, a, b)
	require.Equal(t, a.DeviceID, h.timers[0].DeviceID)
	require.Equal(t, b.DeviceID, h.events[0].DeviceID)
}

func TestSchedule(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                    string
		productErr, scheduleErr error
		status                  ScheduleOutcome
		zero, offline           bool
		degraded                string
	}{
		{"产品不存在", ErrProductNotFound, nil, 0, false, true, ""},
		{"取不到配置", ErrProductUnavailable, nil, 0, false, true, "product_config"},
		{"配置损坏", ErrProductCorrupted, nil, 0, false, true, "product_config"},
		{"未开启", nil, nil, 0, true, true, ""},
		{"登记成功", nil, nil, Scheduled, false, false, ""},
		{"更高版本", nil, nil, Superseded, false, false, ""},
		{"配额不足", nil, nil, QuotaExceeded, false, true, "quota"},
		{"调用失败", nil, ErrProcessing, 0, false, true, "scheduler"},
		{"登记结果异常", nil, nil, 0, false, true, "scheduler"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newFixture(t)
			h.productErr, h.scheduleErr, h.status = tc.productErr, tc.scheduleErr, []ScheduleOutcome{tc.status}
			if tc.zero {
				h.p.Config.Debounce = 0
			}
			e := lifecycle(h.p, Disconnect, "node_down")
			require.NoError(t, h.run(t, e)[0].Err)
			if tc.degraded != "" {
				require.Equal(t, []string{tc.degraded}, h.degraded)
			} else {
				require.Empty(t, h.degraded)
			}
			if tc.offline {
				require.Equal(t, e.ReceiveTime, h.events[0].EventTime)
				require.Equal(t, e.MID, h.events[0].MID)
				require.Equal(t, e.Epoch, h.events[0].State.Epoch)
				require.Equal(t, h.events, h.live)
			} else {
				require.Empty(t, h.events)
			}
		})
	}
	h := newFixture(t)
	e := lifecycle(h.p, Disconnect, "node_down")
	h.status = []ScheduleOutcome{Scheduled}
	older, later := e, e
	older.Epoch--
	later.Bytes = []byte("last")
	h.run(t, older, e, older, later)
	require.Len(t, h.timers, 1)
	require.Equal(t, later.Bytes, h.timers[0].Payload)
	require.ElementsMatch(t, []string{"superseded", "superseded", "superseded", "scheduled"}, h.debounce)
}

func TestDebounceFire(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name              string
		change            func(*SessionResult)
		err, nodeErr      error
		offline, degraded bool
	}{
		{"防抖窗口边界", nil, nil, nil, false, false},
		{"超出容差", func(s *SessionResult) { s.ConnectTime = s.ConnectTime.Add(time.Nanosecond) }, nil, nil, true, false},
		{"设备缺失", func(s *SessionResult) { s.Found = false }, nil, nil, true, false},
		{"同名设备", func(s *SessionResult) { s.DeviceID = idgen.New() }, nil, nil, true, false},
		{"不同租户", func(s *SessionResult) { s.TenantID = idgen.New() }, nil, nil, true, false},
		{"旧会话", func(s *SessionResult) { s.Epoch-- }, nil, nil, true, false},
		{"节点租约无效", func(s *SessionResult) { s.Node = "connector-3" }, nil, nil, true, false},
		{"单条失败", func(s *SessionResult) { s.Err = ErrProcessing }, nil, nil, true, true},
		{"整批失败", nil, ErrProcessing, nil, true, true},
		{"节点读取失败", nil, nil, ErrProcessing, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newFixture(t)
			e := lifecycle(h.p, Disconnect, "node_down")
			fire := e.ReceiveTime.Add(5 * time.Second)
			h.clk.Advance(time.Minute)
			s := SessionResult{
				TenantID: e.TenantID, DeviceID: e.DeviceID, Found: true, Epoch: e.Epoch + 1, Node: "connector-2",
				ConnectTime: fire.Add(time.Second),
			}
			if tc.change != nil {
				tc.change(&s)
			}
			h.sessions, h.sessionErr = []SessionResult{s}, tc.err
			h.nodes, h.nodeErr = []string{"connector-1", "connector-2"}, tc.nodeErr
			require.NoError(t, h.run(t, e)[0].Err)
			require.Empty(t, h.timers)
			require.Equal(t, []error{nil}, h.pipe.Fire(t.Context(), []Expiry{{e, fire}}))
			if tc.offline {
				require.Len(t, h.events, 2)
				require.Equal(t, h.events[0], h.events[1])
				// device 按 epoch 取新，沿用断开时的 epoch 才不会盖掉设备已有的新上线。
				require.False(t, h.events[0].State.Online)
				require.Equal(t, e.Epoch, h.events[0].State.Epoch)
			} else {
				require.Empty(t, h.events)
			}
			if tc.degraded {
				require.Equal(t, []string{"session_read", "session_read"}, h.degraded)
			}
			e.Simulated = true
			require.Equal(t, []error{ErrEnvelopeInvalid}, h.pipe.Fire(t.Context(), []Expiry{{e, fire}}))
		})
	}
}

// TestDebounceNodeLeases 覆盖同批设备分属有效和已回收的节点：整批只读一次节点，没有设备重连时不读，
// 读取失败只影响原本会被判为已重连的设备。
func TestDebounceNodeLeases(t *testing.T) {
	t.Parallel()
	h := newFixture(t)
	h.nodes = []string{"connector-1", "connector-2"}
	expiries := make([]Expiry, 5)
	h.sessions = make([]SessionResult, len(expiries))
	for i, node := range []string{"connector-2", "connector-3", "connector-2", "connector-3", ""} {
		e := lifecycle(h.p, Disconnect, "node_down")
		e.MID, e.DeviceID = idgen.New(), idgen.New()
		expiries[i] = Expiry{Envelope: e, FireTime: e.ReceiveTime.Add(5 * time.Second)}
		h.sessions[i] = SessionResult{
			TenantID: e.TenantID, DeviceID: e.DeviceID, Found: node != "", Epoch: e.Epoch + 1, Node: node,
			ConnectTime: e.ReceiveTime,
		}
	}
	fire := func() []string {
		t.Helper()
		h.events, h.debounce, h.nodeReads = nil, nil, 0
		require.Equal(t, make([]error, len(expiries)), h.pipe.Fire(t.Context(), expiries))
		sent := make([]string, len(h.events))
		for i := range h.events {
			sent[i] = h.events[i].MID.String()
		}
		return sent
	}
	mid := func(i int) string { return expiries[i].Envelope.MID.String() }
	require.Equal(t, []string{mid(1), mid(3), mid(4)}, fire())
	require.Equal(t, []string{"reconnected", "offline", "reconnected", "offline", "offline"}, h.debounce)
	require.Equal(t, 1, h.nodeReads)
	require.Empty(t, h.degraded)

	h.nodeErr = ErrProcessing
	require.Len(t, fire(), 5)
	require.Equal(t, []string{"offline"}, h.debounce)
	require.Equal(t, []string{"session_read", "session_read", "session_read", "session_read"}, h.degraded)
	require.Equal(t, 1, h.nodeReads)

	h.sessions = make([]SessionResult, len(expiries))
	require.Len(t, fire(), 5)
	require.Zero(t, h.nodeReads)
}

type panicSessions struct{}

func (panicSessions) Lookup(context.Context, []DeviceRef) ([]SessionResult, error) { panic("session") }

func (panicSessions) Nodes(context.Context) ([]string, error) { panic("nodes") }

// TestDebounceFireBatch 覆盖一批到期通知的结果互不影响：非法、已重连、发布失败与正常下线各自返回结论。
func TestDebounceFireBatch(t *testing.T) {
	t.Parallel()
	h := newFixture(t)
	require.Empty(t, h.pipe.Fire(t.Context(), nil))
	expiries := make([]Expiry, 4)
	for i := range expiries {
		e := lifecycle(h.p, Disconnect, "node_down")
		e.MID, e.DeviceID = idgen.New(), idgen.New()
		expiries[i] = Expiry{Envelope: e, FireTime: e.ReceiveTime.Add(5 * time.Second)}
	}
	expiries[1].Envelope.Simulated = true
	back := expiries[2]
	h.nodes = []string{"connector-2"}
	h.sessions = []SessionResult{{}, {
		TenantID: back.Envelope.TenantID, DeviceID: back.Envelope.DeviceID, Found: true,
		Epoch: back.Envelope.Epoch + 1, Node: "connector-2", ConnectTime: back.FireTime,
	}, {}}
	h.publishErr = ErrProcessing
	require.Equal(t, []error{nil, ErrEnvelopeInvalid, nil, ErrProcessing}, h.pipe.Fire(t.Context(), expiries))
	require.Len(t, h.events, 2)
	require.Equal(t, expiries[0].Envelope.MID, h.events[0].MID)
	require.Equal(t, expiries[3].Envelope.MID, h.events[1].MID)
	require.ElementsMatch(t, []string{"offline", "reconnected", "offline"}, h.debounce)

	h.pipe.Sessions = panicSessions{}
	require.Equal(t, []error{ErrHandlerPanic, ErrEnvelopeInvalid}, h.pipe.Fire(t.Context(), expiries[:2]))
}
