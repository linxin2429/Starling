//go:build integration

package server

import (
	"fmt"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
)

type telemetryFlow struct {
	*flow
	log   *telemetry.Log
	state *telemetry.State
}

func startTelemetryFlow(t *testing.T) *telemetryFlow {
	t.Helper()
	out := new(telemetryFlow)
	out.flow = startFlow(t, func(f *flow) bool {
		for mq.Partition(f.device, 2) != 0 {
			f.device = idgen.New()
		}
		base := activateProofs(t, f.config, f.conn, 16<<20, 16<<20)
		o := mq.StreamOptions{MaxBytes: 256 << 20}
		require.NoError(t, mq.EnsureStreams(t.Context(), f.conn.JetStream(), mq.TelemetryStreams(2, o, o, o, o)...))
		f.config.Telemetry.Enabled = true
		epoch, err := idgen.Parse(base.Epoch)
		require.NoError(t, err)
		out.log, err = telemetry.NewLog(f.conn, "test", "", epoch, 2)
		require.NoError(t, err)
		out.state = telemetry.NewState(f.conn, epoch)
		return true
	})
	return out
}

func (f *telemetryFlow) sendFrame(t testing.TB, envs ...*eventv1.UplinkEnvelope) int64 {
	t.Helper()
	entries := make([]*eventv1.UplinkFrameEntry, len(envs))
	for i, e := range envs {
		body, err := proto.Marshal(e)
		require.NoError(t, err)
		entries[i] = &eventv1.UplinkFrameEntry{Envelope: body}
	}
	msg, err := telemetry.BuildUplink(t.Context(), mq.NewBuilder("connector", nil, nil), idgen.New(), 0, entries)
	require.NoError(t, err)
	ack, err := f.conn.JetStream().PublishMsg(t.Context(), msg, jetstream.WithExpectStream("TELEMETRY_RAW_0"))
	require.NoError(t, err)
	return int64(ack.Sequence)
}

// waitSource 等来源位置到达 seq。处理快慢取决于机器负载，只在 20 秒内没有任何进展时判定失败。
func (f *telemetryFlow) waitSource(t testing.TB, seq int64) {
	t.Helper()
	for reached := int64(0); reached < seq; {
		next := reached
		require.Eventually(t, func() bool {
			m, err := f.state.SourcePosition(t.Context(), 0)
			if err == nil {
				next = m.Complete()
			}
			return next > reached
		}, 20*time.Second, 25*time.Millisecond, "来源位置停在 %d，没有到达 %d", reached, seq)
		reached = next
	}
}

func (f *telemetryFlow) frame(t *testing.T, seq uint64) *eventv1.TelemetryFrame {
	t.Helper()
	s, err := f.conn.JetStream().Stream(t.Context(), "TELEMETRY_0")
	require.NoError(t, err)
	m, err := s.GetMsg(t.Context(), seq)
	require.NoError(t, err)
	out, err := telemetry.DecodeFrame(&mq.Message{Subject: m.Subject, Header: m.Header, Data: m.Data})
	require.NoError(t, err)
	return out
}

func TestTelemetryLog(t *testing.T) {
	f := startTelemetryFlow(t)
	good := f.newMessage("property/post", postBody)
	unknown := f.newMessage("property/post", `{"id":"8","params":{"nothing":1}}`)
	script := f.newMessage("model/up_raw", "x")
	f.waitSource(t, f.sendFrame(t, good, unknown, script))

	first := f.frame(t, 1)
	require.Len(t, first.GetRecords(), 1)
	var ev eventv1.DeviceEvent
	require.NoError(t, proto.Unmarshal(first.GetRecords()[0].GetEvent(), &ev))
	report := ev.GetProperty()
	require.EqualValues(t, 42, report.GetPoints()[0].GetValue().GetIntValue())
	require.EqualValues(t, 2, report.GetSourcePartition(), "原始日志的来源分区从 P 开始编号")
	require.EqualValues(t, 1, report.GetSourceSeq())
	require.True(t, report.GetPoints()[0].GetRuleEligible())
	require.Equal(t, first.GetRecords()[0].GetEvent(),
		f.wait(t, mq.RealtimeSubject(f.tenant, mq.EventTypeProp), good.Mid, 1).Data)
	require.JSONEq(t, `{"id":"7","code":200,"msg":"success","data":{}}`, string(f.downlink(t, 1).Payload))
	require.Contains(t, string(f.downlink(t, 2).Payload), "nothing", "应答保留出错的标识符")
	require.Len(t, first.GetOutcomes(), 2)
	require.Equal(t, eventv1.TelemetryOutcome_CONCLUSION_REJECTED, first.GetOutcomes()[0].GetConclusion())
	require.Equal(t, eventv1.TelemetryOutcome_CONCLUSION_ISOLATED, first.GetOutcomes()[1].GetConclusion())
	dead := f.wait(t, mq.DLQSubject("processor", "processor-telemetry"), script.Mid, 1)
	require.Equal(t, "2", dead.Header.Get(mq.HeaderDLQIndex))

	// 设备断线后改走另一条链路重发，两条链路共用去重窗口。
	again := f.newMessage("property/post", postBody)
	f.send(t, again, false)
	require.True(t, f.trace(t, again.Mid).GetDuplicate())
	third := f.newMessage("property/post", postBody)
	f.waitSource(t, f.sendFrame(t, third))
	require.Equal(t, eventv1.TelemetryOutcome_CONCLUSION_DUPLICATE, f.frame(t, 2).GetOutcomes()[0].GetConclusion())
	require.Nil(t, f.find(mq.EventSubject(0, mq.EventTypeProp, f.tenant, f.product), "", 1), "常规遥测不再写 EVENTS")

	// 重启期间的上报留在原始日志，启动后从末帧的来源终点继续。
	f.stop()
	later := f.newMessage("property/post", `{"id":"9","params":{"power":43}}`)
	seq := f.sendFrame(t, later)
	f.h, f.stop = runManagedNode(t, f.config)
	f.waitSource(t, seq)
	last := f.frame(t, 3)
	require.Equal(t, f.frame(t, 2).GetThrough().GetSequence(), last.GetStart().GetSequence())
	require.Len(t, last.GetRecords(), 1)
}

// 缺少流或来源代时拒绝启动，不能静默退回现有链路。
func TestTelemetryRequiresStreams(t *testing.T) {
	f := startFlow(t, func(f *flow) bool {
		activateProofs(t, f.config, f.conn, 16<<20, 16<<20)
		return true
	})
	f.stop()
	f.config.Telemetry.Enabled = true
	_, err := New(t.Context(), f.config)
	require.ErrorContains(t, err, "TELEMETRY")
}

// 停机积压后追赶，每条上报恰好写入一次，且按原始次序。日志中的速度供核对设计 §7.3，不作为断言。
func TestTelemetryBacklog(t *testing.T) {
	f := startTelemetryFlow(t)
	f.stop()
	const frames, size, devices = 3000, 10, 200
	ids := make([]string, 0, devices)
	for len(ids) < devices {
		if id := idgen.New(); mq.Partition(id, 2) == 0 {
			ids = append(ids, id.String())
		}
	}
	var last int64
	for i := range frames {
		envs := make([]*eventv1.UplinkEnvelope, size)
		for k := range envs {
			envs[k] = f.newMessage("property/post", fmt.Sprintf(`{"id":"%d-%d","params":{"power":%d}}`, i, k, k))
			envs[k].DeviceId = ids[(i*size+k)%devices]
		}
		last = f.sendFrame(t, envs...)
	}
	f.h, f.stop = runManagedNode(t, f.config)
	f.waitSource(t, last)
	b, err := f.log.Bounds(t.Context(), mq.StreamTelemetry, 0)
	require.NoError(t, err)
	next := 0
	for seq := uint64(1); seq <= b.Last; seq++ {
		for _, r := range f.frame(t, seq).GetRecords() {
			require.EqualValues(t, next, (r.GetSequence()-1)*size+int64(r.GetIndex()), "帧 %d", seq)
			next++
		}
	}
	require.Equal(t, frames*size, next)
	// 位置每秒才写一次，按首末两帧的写入时间计算才准确。
	s, err := f.conn.JetStream().Stream(t.Context(), "TELEMETRY_0")
	require.NoError(t, err)
	first, err := s.GetMsg(t.Context(), 1)
	require.NoError(t, err)
	end, err := s.GetMsg(t.Context(), b.Last)
	require.NoError(t, err)
	done := next - len(f.frame(t, 1).GetRecords())
	t.Logf("单分区追赶 %.0f 条/秒，写成 %d 帧", float64(done)/end.Time.Sub(first.Time).Seconds(), b.Last)
}
