package biz

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/alink"
)

const postBody = `{"id":"7","params":{"power":42}}`

// BenchmarkHandleSingleGroup 使用内存端口，只衡量单组的流水线与调度开销。
func BenchmarkHandleSingleGroup(b *testing.B) {
	for _, name := range []string{"property", "raw"} {
		b.Run(name, func(b *testing.B) {
			h := newFixture(b)
			envs := []Envelope{sampleEnv(h.p, "thing/property/post", postBody)}
			if name == "raw" {
				envs[0] = rawEnvelope(h.p)
			}
			ctx := b.Context()
			b.ReportAllocs()
			for b.Loop() {
				clear(h.codes)
				h.resolved, h.events = h.resolved[:0], h.events[:0]
				h.replies, h.live, h.traces = h.replies[:0], h.live[:0], h.traces[:0]
				h.sample, h.encodeInput = h.sample[:0], h.encodeInput[:0]
				r := h.pipe.HandleBatch(ctx, envs)
				if r[0].Label != "ok" || len(h.events) != 1 || len(h.replies) != 1 {
					b.Fatal("单组报文应成功发布且应答")
				}
			}
		})
	}
}

func TestTopicContract(t *testing.T) {
	t.Parallel()
	type input struct {
		path, target string
		op           operation
	}
	cases := append(make([]input, 0, 32), []input{
		{"thing/property/post", "thing/property/post_reply", post},
		{"thing/event/warn/post", "thing/event/warn/post_reply", post},
		{"thing/batch/post", "thing/batch/post_reply", post},
		{"thing/property/set_reply", "", response},
		{"thing/property/get_reply", "", response},
		{"thing/service/start_reply", "", response},
		{"thing/model/up_raw", "thing/model/up_raw_reply", raw},
		{"thing/model/down_raw_reply", "", raw},
		{"/Product1/meter1/user/a/b", "", custom},
		{"shadow/update", "shadow/get", unsupported},
		{"/ext/ntp/Product1/meter1/request", "", unsupported},
		{"/ota/device/inform/Product1/meter1", "", unsupported},
		{"/ota/device/progress/Product1/meter1", "", unsupported},
		{"/bad", "", reject},
		{"/sys/Product1/meter2/thing/property/post", "", reject},
		{"thing/property/set", "", reject},
		{"thing/property/post_reply", "", reject},
	}...)
	for _, path := range []string{
		"history/post", "pack/post", "config/get", "deviceinfo/update", "deviceinfo/delete", "file/upload/request",
		"file/download", "cert/renew", "topo/add", "topo/delete", "topo/get", "sub/register", "job/update",
		"ota/firmware/get", "log/post",
	} {
		cases = append(cases, input{"thing/" + path, "thing/" + path + "_reply", unsupported})
	}
	for _, c := range cases {
		t.Run(c.path, func(t *testing.T) {
			e := sampleEnv(Product{}, c.path, postBody)
			if strings.HasPrefix(c.path, "/") {
				e.Topic = c.path
			}
			r := classify(e)
			require.Equal(t, c.op, r.op)
			if c.target != "" {
				require.Equal(t, sys+c.target, r.target)
			} else {
				require.Empty(t, r.target)
			}
			e.Simulated = true
			if c.op != post && c.op != custom && c.path != "thing/model/up_raw" {
				require.Equal(t, reject, classify(e).op)
			}
		})
	}
}

func TestDedupAndConfirmation(t *testing.T) {
	t.Parallel()
	h := newFixture(t)
	e := sampleEnv(h.p, "thing/property/post", postBody)
	copyEnv := e
	copyEnv.MID = idgen.New()
	copyEnv.MID[15] = e.MID[15] ^ 1
	copyEnv.ConnectionID = "meter1#456"
	h.clk.Advance(time.Second)
	got := h.run(t, e, copyEnv)
	require.Equal(t, []Result{{Label: "ok"}, {Label: "duplicate"}}, got)
	require.Equal(t, []string{"Product1"}, h.resolved)
	require.Len(t, h.events, 1)
	require.Equal(t, h.events, h.live)
	require.Len(t, h.replies, 2)
	require.Equal(t, copyEnv.ConnectionID, h.replies[1].ConnectionID)
	require.Equal(t, alink.CodeOK, decodeReply(h.replies[0]).Code)
	require.Len(t, h.traces, 2)
	require.True(t, h.traces[1].Duplicate)
	require.Equal(t, time.Second, h.traces[0].Latency)
	require.Equal(t, 1, h.reads)
	require.Equal(t, 1, h.writes)
	require.Equal(t, 1, h.points["property.accepted"])
	require.Equal(t, "ok", h.run(t, e)[0].Label)
	require.Len(t, h.traces, 2)
	require.Len(t, h.sample, 2)
	require.Equal(t, "duplicate", h.run(t, copyEnv)[0].Label)
	require.Len(t, h.replies, 4)
	require.Len(t, h.traces, 3)
	require.Len(t, h.events, 1)
	require.True(t, h.traces[2].Duplicate)
	require.Equal(t, 3, h.hits)
}

func TestPartialFailure(t *testing.T) {
	t.Parallel()
	for _, err := range []error{ErrProcessing, ErrEventInvalid} {
		h := newFixture(t)
		first := sampleEnv(h.p, "thing/property/post", postBody)
		e := sampleEnv(h.p, "thing/batch/post", batchPayload(3))
		second := e
		second.MID = idgen.New()
		h.publishErr = err
		got := h.run(t, first, e, second)
		require.Len(t, h.events, 4)
		require.Len(t, h.traces, 1)
		require.Len(t, h.replies, 1)
		require.Len(t, h.live, 1)
		require.Equal(t, 1, h.writes)
		require.NoError(t, got[0].Err)
		require.ErrorIs(t, got[1].Err, err)
		require.ErrorIs(t, got[2].Err, err)
		require.Equal(t, Permanent(err), got[1].Label == "invalid")
		h.publishErr = nil
		require.NoError(t, h.run(t, e)[0].Err)
		require.Equal(t, h.events[1:4], h.events[4:])
		require.Equal(t, 2, h.writes)
	}
}

func TestProducts(t *testing.T) {
	t.Parallel()
	for _, err := range []error{ErrProductUnavailable, ErrProductCorrupted} {
		h := newFixture(t)
		e := sampleEnv(h.p, "thing/property/get_reply", `{"id":"123","code":200,"data":{"power":1}}`)
		h.productErr = err
		require.ErrorIs(t, h.run(t, e)[0].Err, err)
		require.Empty(t, h.events)
		h.productErr = nil
		h.p.Model.Err = err
		require.ErrorIs(t, h.run(t, e)[0].Err, err)
		require.Len(t, h.events, 1)
		require.NotNil(t, h.events[0].Command)
		require.Empty(t, h.traces)
		require.Zero(t, h.writes)
		h.p.Model.Err = nil
		require.NoError(t, h.run(t, e)[0].Err)
		require.Len(t, h.events, 3)
		require.Equal(t, h.events[0], h.events[1])
	}
	h := newFixture(t)
	e := sampleEnv(h.p, "thing/property/post", postBody)
	h.p.Config.TenantID = idgen.New()
	require.ErrorIs(t, h.run(t, e)[0].Err, ErrEnvelopeInvalid)
	h.productErr = ErrProductNotFound
	require.Equal(t, "device_error", h.run(t, e)[0].Label)
	require.Equal(t, alink.CodeNotFound, decodeReply(h.replies[0]).Code)
	require.Equal(t, "product_not_found", h.traces[0].Reason)
}

func TestRefresh(t *testing.T) {
	t.Parallel()
	h := newFixture(t)
	h.fresh, h.newer = h.p, true
	h.fresh.Config.Lenient = true
	e := sampleEnv(h.p, "thing/property/post", `{"id":"7","params":{"power":9,"other":2}}`)
	another := e
	another.DeviceID = idgen.New()
	require.Equal(t, []Result{{Label: "ok"}, {Label: "ok"}}, h.run(t, e, another))
	require.Equal(t, []string{"Product1"}, h.checked)
	require.Len(t, h.events, 2)
	require.Equal(t, 2, h.points["property.dropped"])
	h.recheckErr = ErrProductUnavailable
	e.DeviceID = idgen.New()
	require.Equal(t, "device_error", h.run(t, e)[0].Label)
	h.recordErr, h.lookupErr = ErrProcessing, ErrProcessing
	h.run(t, e)
	require.Equal(t, 2, h.lookupFailed)
}

func TestUnsupportedAndRefused(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		path         string
		log, invalid bool
		code         alink.Code
		reply        bool
	}{
		{"thing/log/post", false, false, 412, true},
		{"thing/log/post", true, false, 501, true},
		{"shadow/update", false, false, 501, true},
		{"thing/history/post", false, false, 501, true},
		{"thing/property/post", false, true, 403, false},
		{"thing/property/set", false, false, 403, false},
	} {
		h := newFixture(t)
		h.p.Config.DeviceLog = tc.log
		e := sampleEnv(h.p, tc.path, postBody)
		e.InvalidSource = tc.invalid
		require.NoError(t, h.run(t, e)[0].Err)
		require.Equal(t, tc.code, h.traces[0].Code)
		require.Equal(t, tc.reply, len(h.replies) > 0)
		if tc.path == "shadow/update" {
			require.Equal(t, "reply", decodeReply(h.replies[0]).Method)
		}
	}
}

func TestPipelineBudget(t *testing.T) {
	t.Parallel()
	h := newFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	e := sampleEnv(h.p, "thing/property/post", postBody)
	require.ErrorIs(t, h.pipe.HandleBatch(ctx, []Envelope{e})[0].Err, ErrProcessing)
	require.Empty(t, h.events)
}

type controller struct{ pauses, resumes int }

func (c *controller) Pause()  { c.pauses++ }
func (c *controller) Resume() { c.resumes++ }

func TestGate(t *testing.T) {
	t.Parallel()
	var g Gate
	c := new(controller)
	g.Set("product", true)
	g.Bind(c)
	g.Set("product", true)
	g.Set("events", true)
	g.Set("product", false)
	g.Set("product", false)
	require.True(t, g.Paused())
	require.Equal(t, 1, c.pauses)
	require.Zero(t, c.resumes)
	g.Set("events", false)
	g.Set("events", false)
	require.False(t, g.Paused())
	require.Equal(t, 1, c.resumes)
	g.Set("product", true)
	require.Equal(t, 2, c.pauses)
}
