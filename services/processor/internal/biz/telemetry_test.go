package biz

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
)

// codecDouble 按设备名返回字节或错误，失败与 panic 都只影响对应的上报。
type codecDouble map[string]error

var errPanic = errors.New("panic")

func (c codecDouble) Encode(e *Event) ([]byte, error) {
	switch err := c[e.DeviceName]; {
	case errors.Is(err, errPanic):
		panic("encode")
	case err != nil:
		return nil, err
	default:
		return []byte(e.MID.String()), nil
	}
}

func telemetryFixture(t *testing.T, codec codecDouble) *fixture {
	t.Helper()
	h := newFixture(t)
	h.pipe.Codec = codec
	return h
}

func (h *fixture) telemetry(name, body string) Envelope {
	e := sampleEnv(h.p, "thing/property/post", body)
	e.DeviceName, e.Topic = name, "/sys/Product1/"+name+"/thing/property/post"
	e.QoS = 1
	e.Delivery = &InputPosition{SourcePosition: SourcePosition{Epoch: idgen.NewString(), Partition: 9, Sequence: 3}}
	return e
}

func conclusions(items []Assessment) []Conclusion {
	out := make([]Conclusion, len(items))
	for i := range items {
		out[i] = items[i].Conclusion
	}
	return out
}

func TestAssessIsolatesSingleReport(t *testing.T) {
	t.Parallel()
	h := telemetryFixture(t, codecDouble{"bad1": ErrEventInvalid, "panic1": errPanic})
	const ok = `{"id":"1","params":{"power":4}}`
	other := h.telemetry("meter1", ok)
	other.TenantID = idgen.New()
	raw := h.telemetry("meter1", ok)
	raw.Topic = "/sys/Product1/meter1/thing/model/up_raw"
	got, err := h.pipe.Assess(t.Context(), []Envelope{
		h.telemetry("meter1", ok), h.telemetry("bad1", ok), h.telemetry("panic1", ok), other, raw,
		h.telemetry("meter1", `{"id":"1","params":{"power":400}}`),
		h.telemetry("meter1", ok),
	})
	require.NoError(t, err)
	require.Equal(t, []Conclusion{Accepted, Isolated, Isolated, Isolated, Isolated, Rejected, Accepted}, conclusions(got))
	require.Equal(t, []string{"event_invalid", "handler_panic", "envelope_invalid", "envelope_invalid"},
		[]string{got[1].Reason, got[2].Reason, got[3].Reason, got[4].Reason})
}

// 逐条重算时每条都看不到同批的首项，仍须只产出一次。
func TestAssessPanicKeepsBatchDedup(t *testing.T) {
	t.Parallel()
	h := telemetryFixture(t, codecDouble{})
	e := h.telemetry("meter1", `{"id":"1","params":{"power":4}}`)
	again := e
	again.MID = idgen.New()
	h.pipe.Products = &panicOnce{Products: h}
	got, err := h.pipe.Assess(t.Context(), []Envelope{e, again})
	require.NoError(t, err)
	require.Equal(t, []Conclusion{Accepted, Repeated}, conclusions(got))
	require.Len(t, got[0].Records, 1)
	require.Empty(t, got[1].Records)
}

type panicOnce struct {
	Products
	done bool
}

func (p *panicOnce) Resolve(ctx context.Context, keys []string) (map[string]Product, map[string]error) {
	if !p.done {
		p.done = true
		panic("resolve")
	}
	return p.Products.Resolve(ctx, keys)
}

// 依赖不可用时整批返回错误，由调用方原地等待，不能写成任何结论。
func TestAssessDependencyFailure(t *testing.T) {
	t.Parallel()
	h := telemetryFixture(t, codecDouble{})
	h.productErr = ErrProductUnavailable
	e := h.telemetry("meter1", `{"id":"1","params":{"power":4}}`)
	_, err := h.pipe.Assess(t.Context(), []Envelope{e})
	require.ErrorIs(t, err, ErrProductUnavailable)
	h.productErr = nil
	h.p.Model = Model{Err: ErrProductUnavailable}
	_, err = h.pipe.Assess(t.Context(), []Envelope{e})
	require.ErrorIs(t, err, ErrProductUnavailable, "物模型查询失败")
	h.p.Model = Model{Err: ErrProductCorrupted}
	got, err := h.pipe.Assess(t.Context(), []Envelope{e})
	require.NoError(t, err)
	require.Equal(t, "product_corrupted", got[0].Reason)
	h.p.Model = Model{Err: ErrProductFailing}
	got, err = h.pipe.Assess(t.Context(), []Envelope{e})
	require.NoError(t, err, "只有这个产品无法读取时隔离，不让整个分区等待")
	require.Equal(t, "product_unavailable", got[0].Reason)
}

// 去重窗口读写失败时照常处理，不影响提交。
func TestAssessWithoutWindow(t *testing.T) {
	t.Parallel()
	h := telemetryFixture(t, codecDouble{})
	h.lookupErr, h.recordErr = ErrProcessing, ErrProcessing
	e := h.telemetry("meter1", `{"id":"1","params":{"power":4}}`)
	got, err := h.pipe.Assess(t.Context(), []Envelope{e})
	require.NoError(t, err)
	require.Equal(t, []Conclusion{Accepted}, conclusions(got))
	results := h.pipe.Settle(t.Context(), []Settlement{
		{Envelope: e, Assessment: got[0], Outputs: []Output{{MID: e.MID, Property: true}}},
	})
	require.Equal(t, []Result{{Label: "ok"}}, results)
	require.Len(t, h.replies, 1)
	require.Len(t, h.live, 1)
}

func TestAssessParallelBatch(t *testing.T) {
	t.Parallel()
	h := telemetryFixture(t, codecDouble{})
	envs := make([]Envelope, TelemetryBatch)
	for i := range envs {
		envs[i] = h.telemetry("meter1", `{"id":"1","params":{"power":4}}`)
	}
	got, err := h.pipe.Assess(t.Context(), envs)
	require.NoError(t, err)
	for i := range got {
		require.Equal(t, idgen.Derive(envs[i].MID, 0).String(), string(got[i].Records[0]), "结果与输入一一对应")
	}
}
