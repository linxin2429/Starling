package biz

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/trace"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/protocol/alink"
)

// fixture 在提交点保留可断言的数据，端口调用与真实消费一样允许并发。
type fixture struct {
	mu                                                                 sync.Mutex
	clk                                                                *clock.Fake
	p                                                                  Product
	pipe                                                               *Pipeline
	events                                                             []Event
	replies                                                            []Reply
	live                                                               []Event
	traces                                                             []MessageTrace
	deferred                                                           []Envelope
	resolved                                                           []string
	checked                                                            []string
	productErr, recheckErr, recordErr, lookupErr, publishErr, deferErr error
	fresh                                                              Product
	newer                                                              bool
	codes                                                              map[DedupKey]DedupEntry
	reads, writes                                                      int
	cancelErr, scheduleErr, sessionErr                                 error
	status                                                             []ScheduleOutcome
	timers                                                             []DebounceTimer
	cancel                                                             []DebounceRef
	sessions                                                           []SessionResult
	nodes                                                              []string
	nodeErr                                                            error
	nodeReads                                                          int
	debounce, degraded                                                 []string
	canceled, lookupFailed                                             int
	poolDown                                                           bool
	decodeErr, encodeErr, transformErr                                 error
	decoded, encoded, transformed                                      ScriptOutput
	decodes, encodes, transforms                                       int
	encodeInput                                                        []ScriptInput
	freeze, proceed                                                    chan struct{}
	sample                                                             []time.Duration
	hits, miss, overload                                               int
	points                                                             map[string]int
}

func newFixture(t testing.TB) *fixture {
	t.Helper()
	p := sampleProduct(t)
	h := &fixture{
		p: p, clk: clock.NewFake(time.UnixMilli(1700000000000).UTC()),
		codes: make(map[DedupKey]DedupEntry), points: make(map[string]int),
		decoded:     ScriptOutput{Code: 200, Data: []byte(`{"method":"thing.property.post","id":"n","params":{"power":8}}`)},
		transformed: ScriptOutput{Code: 200, Data: []byte(`{"v":42}`)},
		encoded:     ScriptOutput{Code: 200, Data: []byte("binary")},
	}
	h.pipe = NewPipeline(Dependencies{
		Clock: h.clk, Products: h, Scripts: h, Timers: h, Sessions: sessionReader{h}, Window: h,
		Publisher: h, Notify: h, Metrics: h,
	}, 2, 32)
	return h
}

func (h *fixture) run(t testing.TB, envs ...Envelope) []Result {
	t.Helper()
	return h.pipe.HandleBatch(t.Context(), envs)
}

func (h *fixture) Resolve(_ context.Context, keys []string) (map[string]Product, map[string]error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.resolved = append(h.resolved, keys...)
	return map[string]Product{"Product1": h.p}, map[string]error{"Product1": h.productErr}
}

func (h *fixture) Recheck(_ context.Context, key string) (Product, bool, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.checked = append(h.checked, key)
	return h.fresh, h.newer, h.recheckErr
}

func (h *fixture) Schedule(_ context.Context, timers []DebounceTimer) ([]ScheduleOutcome, error) {
	h.timers = append(h.timers, timers...)
	return h.status, h.scheduleErr
}

func (h *fixture) Cancel(_ context.Context, refs []DebounceRef) error {
	h.cancel = append(h.cancel, refs...)
	return h.cancelErr
}

type sessionReader struct{ *fixture }

func (s sessionReader) Lookup(_ context.Context, _ []DeviceRef) ([]SessionResult, error) {
	return s.sessions, s.sessionErr
}

func (s sessionReader) Nodes(context.Context) ([]string, error) {
	s.nodeReads++
	return s.nodes, s.nodeErr
}

func withoutSource(k DedupKey) DedupKey { k.Source = [2]byte{}; return k }
func (h *fixture) Lookup(_ context.Context, keys []DedupKey) ([]DedupHit, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.reads += len(keys)
	out := make([]DedupHit, len(keys))
	for i, k := range keys {
		row, found := h.codes[withoutSource(k)]
		out[i] = DedupHit{Found: found, Own: k.Source == row.Key.Source, Code: row.Code}
	}
	return out, h.lookupErr
}

func (h *fixture) Record(_ context.Context, entries []DedupEntry) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.writes += len(entries)
	if h.recordErr == nil {
		for _, row := range entries {
			h.codes[withoutSource(row.Key)] = row
		}
	}
	return h.recordErr
}

func (h *fixture) PublishEvents(_ context.Context, events []Event) []Published {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.events = append(h.events, events...)
	out := make([]Published, len(events))
	for i := range events {
		out[i].Bytes = events[i].MID[:]
	}
	out[len(out)-1].Err = h.publishErr
	return out
}

func (h *fixture) Defer(_ context.Context, envs []Envelope, _ string) []error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.deferred = append(h.deferred, envs...)
	errs := make([]error, len(envs))
	for i := range errs {
		errs[i] = h.deferErr
	}
	return errs
}

func (h *fixture) Trace(_ context.Context, traces []MessageTrace) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.traces = append(h.traces, traces...)
}

func (h *fixture) Realtime(_ context.Context, ev Event, _ []byte) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.live = append(h.live, ev)
}

func (h *fixture) Reply(_ context.Context, r Reply) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.replies = append(h.replies, r)
	if h.proceed != nil && r.Topic == sys+"thing/property/post_reply" {
		close(h.proceed)
	}
}

func (h *fixture) Pool(uuid.UUID) string     { return "p0" }
func (h *fixture) PoolAvailable(string) bool { return !h.poolDown }
func scriptResults(in []ScriptInput, out ScriptOutput) []ScriptOutput {
	result := make([]ScriptOutput, len(in))
	for i := range in {
		result[i] = out
	}
	return result
}

func (h *fixture) Decode(ctx context.Context, _ ScriptRef, in []ScriptInput) ([]ScriptOutput, error) {
	if h.freeze != nil {
		close(h.freeze)
		select {
		case <-h.proceed:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.decodes++
	return scriptResults(in, h.decoded), h.decodeErr
}

func (h *fixture) Encode(_ context.Context, _ ScriptRef, in []ScriptInput) ([]ScriptOutput, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.encodes++
	h.encodeInput = append(h.encodeInput, in...)
	return scriptResults(in, h.encoded), h.encodeErr
}

func (h *fixture) Transform(_ context.Context, _ ScriptRef, in []ScriptInput) ([]ScriptOutput, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.transforms++
	return scriptResults(in, h.transformed), h.transformErr
}

func (h *fixture) Latency(_ context.Context, _ string, _ *trace.SpanContext, d time.Duration) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.sample = append(h.sample, d)
}
func (*fixture) Stage(context.Context, string, time.Duration) {}
func (h *fixture) Points(kind, result string, n int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.points[kind+"."+result] += n
}

func (h *fixture) Dedup(hit bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if hit {
		h.hits++
	} else {
		h.miss++
	}
}

func (h *fixture) DedupError() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.lookupFailed++
}

func (h *fixture) Debounce(result string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.debounce = append(h.debounce, result)
}

func (h *fixture) Degraded(cause string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.degraded = append(h.degraded, cause)
}
func (h *fixture) CancelFailure()           { h.canceled++ }
func (*fixture) ScriptRetry(string, string) {}
func (h *fixture) OverloadRejected(string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.overload++
}

func decodeReply(r Reply) alink.Reply {
	out, err := alink.ParseReply(r.Payload)
	if err != nil {
		return alink.Reply{}
	}
	return out
}
