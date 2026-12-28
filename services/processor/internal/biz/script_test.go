package biz

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/alink"
)

func rawEnvelope(p Product) Envelope {
	e := sampleEnv(p, "thing/model/up_raw", "raw")
	e.Bytes = []byte("original")
	return e
}

func TestRawAndOrdinaryProgressIndependently(t *testing.T) {
	t.Parallel()
	h := newFixture(t)
	h.freeze, h.proceed = make(chan struct{}), make(chan struct{})
	ordinary := sampleEnv(h.p, "thing/property/post", postBody)
	r := h.run(t, rawEnvelope(h.p), ordinary)
	require.Equal(t, []Result{{Label: "ok"}, {Label: "ok"}}, r)
	require.Len(t, h.events, 2)
	require.Len(t, h.replies, 2)
	require.Equal(t, ordinary.MID, h.events[0].MID)
	require.Equal(t, "binary", string(h.replies[1].Payload))
	require.Equal(t, "thing.property.post", decodeReply(Reply{Payload: h.encodeInput[0].Data}).Method)
}

func TestScriptDecodeFailures(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name                                   string
		err                                    error
		retry                                  uint64
		down, missing, saturated, transferFail bool
		label                                  string
		code                                   alink.Code
	}{
		{name: "无脚本", missing: true, label: "script_error", code: 6800},
		{name: "源码不符", err: ErrScriptCorrupted, label: "invalid"},
		{name: "平台失败转存", err: ErrPoolUnavailable, label: "deferred"},
		{name: "池熔断转存", down: true, label: "deferred"},
		{name: "转存失败", err: ErrPoolUnavailable, transferFail: true, label: "retry"},
		{name: "重试池失败", err: ErrPoolUnavailable, retry: 2, label: "retry"},
		{name: "租户过载转存", err: ErrTenantOverloaded, label: "deferred"},
		{name: "流已过半", err: ErrTenantOverloaded, saturated: true, label: "script_error", code: 6801},
		{name: "已过半平台仍可转存", err: ErrPoolUnavailable, saturated: true, label: "deferred"},
		{name: "过载退避", err: ErrTenantOverloaded, retry: 19, label: "retry"},
		{name: "过载最后一次", err: ErrTenantOverloaded, retry: 20, label: "script_error", code: 6801},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newFixture(t)
			e := rawEnvelope(h.p)
			h.decodeErr, h.poolDown = tc.err, tc.down
			e.NumDelivered, e.Retry = tc.retry, tc.retry != 0
			if tc.missing {
				h.p.Config.ScriptVersion = 0
			}
			if tc.transferFail {
				h.deferErr = ErrProcessing
			}
			if tc.saturated {
				h.pipe.SetRetryUsage(500, 1000)
			}
			require.Equal(t, tc.label, h.run(t, e)[0].Label)
			require.Empty(t, h.events)
			if tc.label == "deferred" {
				require.Len(t, h.deferred, 1)
				require.Equal(t, e, h.deferred[0])
			}
			if tc.code != 0 {
				require.Equal(t, tc.code, h.traces[0].Code)
				require.Equal(t, tc.code, decodeReply(h.replies[0]).Code)
				require.Zero(t, h.encodes)
			} else {
				require.Empty(t, h.traces)
				require.Empty(t, h.replies)
				require.Empty(t, h.sample)
			}
		})
	}
}

func TestEncodingFailures(t *testing.T) {
	t.Parallel()
	for _, err := range []error{nil, ErrScriptCorrupted, ErrTenantOverloaded, ErrPoolUnavailable} {
		h := newFixture(t)
		h.p.Config.Debug = true // 编码转存的信封结果为 200，开启调试才能核对重新处理不再产生追踪
		e := rawEnvelope(h.p)
		h.encodeErr, h.encoded.Code = err, 6802
		first := h.run(t, e)[0]
		require.Len(t, h.events, 1)
		require.Len(t, h.live, 1)
		require.Len(t, h.traces, 1)
		require.Equal(t, 1, h.writes)
		if errors.Is(err, ErrPoolUnavailable) {
			require.Equal(t, "deferred", first.Label)
			require.Empty(t, h.replies)
			e.Retry = true
			require.Equal(t, "retry", h.run(t, e)[0].Label)
			h.encodeErr, h.encoded.Code = nil, 200
			require.Equal(t, "ok", h.run(t, e)[0].Label)
			require.Len(t, h.events, 1)
			require.Len(t, h.traces, 1)
			require.Len(t, h.sample, 1)
			require.Equal(t, "binary", string(h.replies[0].Payload))
		} else {
			require.Equal(t, "ok", first.Label)
			require.Equal(t, "reply_encode_failed", h.traces[0].Reason)
			require.Equal(t, alink.CodeOK, decodeReply(h.replies[0]).Code)
			require.Empty(t, h.deferred)
		}
	}
	h := newFixture(t)
	h.p.Config.Debug = true
	e := rawEnvelope(h.p)
	h.pipe.Clock = clock.Real()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	got := h.pipe.HandleBatch(ctx, []Envelope{e})
	require.ErrorIs(t, got[0].Err, ErrProcessing)
	require.Len(t, h.traces, 1)
	require.Empty(t, h.replies)
}

func TestDownRawFailures(t *testing.T) {
	t.Parallel()
	for _, out := range []ScriptOutput{
		{Code: 200, Data: []byte(`[{"method":"thing.property.get","code":200}]`)},
		{Code: 200, Data: []byte("invalid")},
		{Code: 6801, Reason: "script_circuit_open"},
		{Code: 6802, Reason: "script_timeout"},
	} {
		h := newFixture(t)
		e := sampleEnv(h.p, "thing/model/down_raw_reply", "abc")
		h.decoded = out
		require.Equal(t, "script_error", h.run(t, e)[0].Label)
		require.Empty(t, h.replies)
		require.Len(t, h.traces, 1)
		require.Empty(t, h.events)
	}
}

func TestCustomAndSimulation(t *testing.T) {
	t.Parallel()
	h := newFixture(t)
	e := sampleEnv(h.p, "", "payload")
	e.Topic = "/Product1/meter1/user/temp"
	e.Simulated = true
	require.Equal(t, "forbidden", h.run(t, e)[0].Label)
	require.Len(t, h.checked, 1)
	e.Simulated = false
	require.Equal(t, "ok", h.run(t, e)[0].Label)
	require.Zero(t, h.transforms)
	require.Equal(t, alink.Code(0), h.events[0].Raw.Code)
	h.fresh, h.newer = h.p, true
	h.fresh.Config.Publishers = map[string]bool{"temp": true}
	e.Simulated = true
	require.Equal(t, "ok", h.run(t, e)[0].Label)
	require.True(t, h.events[1].Simulated)
	require.Equal(t, `{"v":42}`, h.events[1].Raw.ContentJSON)
	h.transformed = ScriptOutput{Code: 6801, Reason: "script_failed"}
	require.Equal(t, "script_error", h.run(t, e)[0].Label)
	require.Equal(t, e.Payload, h.events[2].Raw.Payload)
	require.Empty(t, h.events[2].Raw.ContentJSON)
	require.Empty(t, h.replies)
	require.Zero(t, h.reads)
	require.Zero(t, h.writes)
}

func TestScriptBatchLimits(t *testing.T) {
	t.Parallel()
	p := sampleProduct(t)
	jobs := make([]*work, 64)
	large := make([]byte, 256<<10)
	for i := range jobs {
		e := rawEnvelope(p)
		if i < 32 {
			e.Payload = large
		}
		jobs[i] = &work{p: p, e: e}
	}
	calls := batchScripts(jobs, false)
	require.Len(t, calls, 5)
	for _, call := range calls {
		require.LessOrEqual(t, len(call.inputs), 16)
		require.LessOrEqual(t, call.bytes, 7<<19)
	}
}

func TestScriptOverload(t *testing.T) {
	t.Parallel()
	h := newFixture(t)
	e := rawEnvelope(h.p)
	h.decodeErr = ErrTenantOverloaded
	require.Equal(t, "deferred", h.run(t, e)[0].Label)
	h.decodeErr = nil
	require.Equal(t, "deferred", h.run(t, e)[0].Label)
	require.Equal(t, 1, h.decodes)
	h.clk.Advance(30 * time.Second)
	require.Equal(t, "ok", h.run(t, e)[0].Label)
	require.Equal(t, 2, h.decodes)

	load := newScriptLoad(2, 3)
	a, b, c := idgen.New(), idgen.New(), idgen.New()
	now := h.clk.Now()
	require.NoError(t, load.admit(a, "p0", 2, now, true, false))
	require.ErrorIs(t, load.admit(b, "p0", 2, now, true, false), ErrPoolUnavailable)
	require.NoError(t, load.admit(a, "p0", 1, now, true, true))
	load.finish(a, "p0", now, false, false, time.Second)
	load.finish(a, "p0", now, false, false, time.Second)
	load.finish(a, "p0", now, true, false, time.Second)
	for range 900 {
		require.True(t, load.reserve(a, 10, now, true))
	}
	require.False(t, load.reserve(a, 10, now, true))
	require.True(t, load.reserve(a, 10, now.Add(time.Second), true))
	require.True(t, load.reserve(a, 10, now, false))
	require.True(t, load.reserve(c, 10, now, true))
	for range maxTrackedTenants {
		load.tenant(idgen.New())
	}
	require.Len(t, load.tenants, maxTrackedTenants)
}

func TestSustainedOverload(t *testing.T) {
	t.Parallel()
	id := idgen.New()
	start := time.UnixMilli(1700000000000)
	at := func(ms int) time.Time { return start.Add(time.Duration(ms) * time.Millisecond) }
	occupied := func(n int) *scriptLoad {
		load := newScriptLoad(2, 32)
		require.NoError(t, load.admit(id, "p0", n, start, true, false))
		return load
	}
	for _, tc := range []struct {
		name           string
		load           *scriptLoad
		at             int
		lagging, retry bool
		want           error
	}{
		{"用满不足 1 秒", occupied(3), 999, true, false, nil},
		{"连续用满 1 秒", occupied(3), 1000, true, false, ErrTenantOverloaded},
		{"只占满名额没有排队", occupied(2), 1500, true, false, nil},
		{"主消费没有积压", occupied(3), 1500, false, false, nil},
		{"补处理始终尝试", occupied(3), 1500, true, true, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.ErrorIs(t, tc.load.admit(id, "p0", 1, at(tc.at), tc.lagging, tc.retry), tc.want)
		})
	}

	// 未完成的调用回到名额以内后重新计时。
	load := occupied(3)
	load.finish(id, "p0", at(300), false, false, time.Millisecond)
	require.NoError(t, load.admit(id, "p0", 1, at(700), true, false))
	require.NoError(t, load.admit(id, "p0", 1, at(1699), true, false))
	require.ErrorIs(t, load.admit(id, "p0", 1, at(1700), true, false), ErrTenantOverloaded)
	// 进入后 30 秒内即使不再积压也直接转存。
	require.ErrorIs(t, load.admit(id, "p0", 1, at(31699), false, false), ErrTenantOverloaded)
	for range 4 {
		load.finish(id, "p0", at(31699), false, false, time.Millisecond)
	}
	require.NoError(t, load.admit(id, "p0", 1, at(31700), true, false))
}

// 依赖停顿后各批同时追赶，调用持续排队，但积压在缩短，不能当成脚本供不应求。
func TestCatchUpIsNotOverload(t *testing.T) {
	t.Parallel()
	id := idgen.New()
	start := time.UnixMilli(1700000000000)
	for _, tc := range []struct {
		name string
		ages []int // 名额用满后每 250 毫秒一批，各批最早消息的年龄
		want error
	}{
		{"积压快速缩短", []int{900, 850, 780, 700, 630, 560}, nil},
		{"积压持平", []int{700, 700, 700, 700, 700, 700}, ErrTenantOverloaded},
		{"积压增长", []int{510, 540, 570, 600, 630, 660}, ErrTenantOverloaded},
		{"按当前速度很久才能追上", []int{60000, 59500, 59000, 58500, 58000, 57500}, ErrTenantOverloaded},
		{"个别分区暂时较新", []int{700, 700, 700, 700, 700, 520, 700}, ErrTenantOverloaded},
		{"上一批在停顿之前", []int{700, 0, 0, 0, 0, 0, 700}, ErrTenantOverloaded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			load := newScriptLoad(2, 32)
			require.NoError(t, load.admit(id, "p0", 3, start, true, false))
			var err error
			for i, age := range tc.ages {
				if age == 0 {
					continue
				}
				now := start.Add(time.Duration(i) * 250 * time.Millisecond)
				lagging := load.observe(time.Duration(age)*time.Millisecond, now)
				require.True(t, lagging)
				err = load.admit(id, "p0", 1, now, lagging, false)
			}
			require.ErrorIs(t, err, tc.want)
		})
	}
}

// 补处理每批有多次调用同时发出，不能把它们当成主消费的排队，否则旁路到期后会立即重新进入。
func TestRetryCallsDoNotExtendBypass(t *testing.T) {
	t.Parallel()
	load := newScriptLoad(2, 32)
	id, now := idgen.New(), time.UnixMilli(1700000000000)
	require.NoError(t, load.admit(id, "p0", 8, now, false, true))
	now = now.Add(time.Minute)
	require.NoError(t, load.admit(id, "p0", 1, now, true, false))
	load.finish(id, "p0", now, true, true, 0)
	require.NoError(t, load.admit(id, "p0", 1, now, true, false))
	load.finish(id, "p0", now, false, true, 0)
	require.ErrorIs(t, load.admit(id, "p0", 1, now, false, false), ErrTenantOverloaded)
	require.Equal(t, 8, load.tenant(id).active)
}
