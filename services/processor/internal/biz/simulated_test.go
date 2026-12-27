package biz

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/alink"
)

// 走完解码、逐项校验、确认和推送，防止追踪中的事件数掩盖整封漏发。
func TestSimulatedRawMixedPublish(t *testing.T) {
	t.Parallel()
	const (
		prop = `{"method":"thing.property.post","id":"raw-debug-1","params":{"power":8}}`
		set  = `{"method":"thing.property.set","id":"cmd","code":200,"msg":"ok","data":{}}`
		get  = `{"method":"thing.property.get","id":"cmd","code":200,"data":{"power":55}}`
		bad  = `{"method":"thing.property.get","code":200}`
		warn = `{"method":"thing.event.warn.post","id":"2","params":{"value":{"value":7}}}`
	)
	for _, tc := range []struct {
		name, body string
		retry      bool
		events     int
	}{
		{"合法属性后跟指令应答", prop + "," + set, false, 1},
		{"先丢弃读属性应答再处理上报", get + "," + prop, false, 1},
		{"转存混合应答与两个合法请求", prop + "," + set + "," + get + "," + warn, true, 2},
		{"非法应答不阻止属性上报", bad + "," + prop, false, 1},
		{"只有应答", set + "," + get, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newFixture(t)
			e := sampleEnv(h.p, "thing/model/up_raw", "raw")
			e.Simulated, e.Retry = true, tc.retry
			h.decoded.Data = []byte("[" + tc.body + "]")
			require.Equal(t, []Result{{Label: "forbidden"}}, h.run(t, e))
			require.Len(t, h.events, tc.events)
			// §6.5 只将属性和状态推送至实时流，告警事件只写 EVENTS。
			require.Len(t, h.live, min(1, tc.events))
			for i := range h.events {
				ev := &h.events[i]
				require.True(t, ev.Simulated)
				require.Equal(t, e.Identity, ev.Identity)
				require.Equal(t, idgen.Derive(e.MID, uint32(i)), ev.MID)
				require.Nil(t, ev.Command)
				require.Nil(t, ev.Delivery)
				require.Nil(t, ev.State)
			}
			if tc.events > 0 {
				require.Equal(t, h.events[0], h.live[0])
				require.Len(t, h.events[0].Points, 1)
				require.Equal(t, "power", h.events[0].Points[0].Identifier)
				require.EqualValues(t, 8, h.events[0].Points[0].Value.Int)
				require.Equal(t, 1, h.points["property.accepted"])
			}
			if tc.events > 1 {
				require.NotNil(t, h.events[1].Report)
				require.Equal(t, "warn", h.events[1].Report.ID)
			}
			require.Len(t, h.traces, 1)
			tr := h.traces[0]
			require.Equal(t, e.MID, tr.MID)
			require.True(t, tr.Simulated)
			require.Equal(t, alink.CodeForbidden, tr.Code)
			require.Equal(t, "simulated_forbidden", tr.Reason)
			require.Equal(t, tc.events, tr.EventCount)
			require.Empty(t, h.replies)
			require.Zero(t, h.encodes)
			require.Zero(t, h.reads+h.writes)
			require.Empty(t, h.timers)
			require.Empty(t, h.cancel)
		})
	}
}

func TestSimulatedRawMixedPublishRetry(t *testing.T) {
	t.Parallel()
	h := newFixture(t)
	e := sampleEnv(h.p, "thing/model/up_raw", "raw")
	e.Simulated = true
	h.decoded.Data = []byte(`[{"method":"thing.property.post","params":{"power":8}},
	{"method":"thing.property.set","id":"cmd","code":200}]`)
	h.publishErr = ErrProcessing
	require.ErrorIs(t, h.run(t, e)[0].Err, ErrProcessing)
	require.Empty(t, h.live)
	require.Empty(t, h.traces)
	h.publishErr = nil
	e.NumDelivered++
	require.Equal(t, []Result{{Label: "forbidden"}}, h.run(t, e))
	require.Len(t, h.events, 2)
	require.Equal(t, h.events[0], h.events[1])
	require.Len(t, h.live, 1)
	require.Len(t, h.traces, 1)
	require.Zero(t, h.reads+h.writes)
}

func TestForbiddenSignalsHaveNoSideEffects(t *testing.T) {
	t.Parallel()
	h := newFixture(t)
	kinds := [...]Kind{Connect, Disconnect, SubLogin, SubLogout, Delivered}
	inputs := make([]Envelope, 0, 2*len(kinds))
	for _, kind := range kinds {
		e := sampleEnv(h.p, "", "")
		e.Kind, e.Reason, e.Simulated = kind, "gateway_offline", true
		inputs = append(inputs, e)
		e.MID, e.Simulated, e.InvalidSource = idgen.New(), false, true
		inputs = append(inputs, e)
	}
	for _, result := range h.run(t, inputs...) {
		require.Equal(t, Result{Label: "forbidden"}, result)
	}
	require.Empty(t, h.resolved)
	require.Empty(t, h.events)
	require.Empty(t, h.live)
	require.Empty(t, h.traces)
	require.Empty(t, h.timers)
	require.Empty(t, h.cancel)
}

func TestRejectedRawEnvelopeNeverExecutes(t *testing.T) {
	t.Parallel()
	h := newFixture(t)
	forged := sampleEnv(h.p, "thing/model/up_raw", "raw")
	forged.InvalidSource = true
	down := sampleEnv(h.p, "thing/model/down_raw_reply", "raw")
	down.Simulated = true
	require.Equal(t, []Result{{Label: "forbidden"}, {Label: "forbidden"}}, h.run(t, forged, down))
	require.Zero(t, h.decodes)
	require.Len(t, h.traces, 2)
	for _, tr := range h.traces {
		require.Equal(t, alink.CodeForbidden, tr.Code)
		require.Zero(t, tr.EventCount)
	}
	require.Empty(t, h.events)
	require.Empty(t, h.live)
	require.Empty(t, h.replies)
}
