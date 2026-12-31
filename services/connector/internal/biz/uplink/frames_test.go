package uplink

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

const (
	reportKey    = "Product0001"
	reportDevice = "device-1"
	reportTopic  = "/sys/" + reportKey + "/" + reportDevice + "/thing/property/post"
)

var errBus = errors.New("总线故障")

// frames 记录封帧与发送。blocked 非空时 Seal 等待它关闭，用于在封帧期间插入新的上报。
type frames struct {
	sealed  chan *sealedFrame
	blocked chan struct{}
	invalid error
	broken  error
	size    int
}

type sealedFrame struct {
	partition int
	names     []string
	sent      chan chan error
}

func (p *frames) Encode(_ context.Context, e *biz.Envelope) (biz.FrameEntry, error) {
	body := e.Message.Payload
	if p.size > 0 {
		body = append(make([]byte, p.size-len(body)), body...)
	}
	return biz.FrameEntry{Envelope: body}, p.invalid
}

func (p *frames) Seal(_ context.Context, part int, entries []biz.FrameEntry) (biz.Frame, error) {
	if p.blocked != nil {
		<-p.blocked
	}
	if p.broken != nil {
		return nil, p.broken
	}
	f := &sealedFrame{partition: part, sent: make(chan chan error, 16)}
	for _, entry := range entries {
		f.names = append(f.names, string(entry.Envelope[max(0, len(entry.Envelope)-3):]))
	}
	p.sealed <- f
	return f, nil
}

func (f *sealedFrame) Send(context.Context) <-chan error {
	done := make(chan error, 1)
	f.sent <- done
	return done
}

type frameEnv struct {
	*env
	port *frames
}

func framing(t *testing.T) *frameEnv {
	t.Helper()
	s := setup(t)
	port := &frames{sealed: make(chan *sealedFrame, 16)}
	WithFrames(port)(s.Service)
	s.regular, s.unconfirmed = NewBudget(4096, 4), NewBudget(1024, 4)
	s.cfg.InflightPerConnection = 1024
	s.stream, s.results = s.NewStream(), make(chan biz.Ack, 1024)
	for p := range 4 {
		s.parts.SetFraming(p, true)
	}
	return &frameEnv{env: s, port: port}
}

func (e *frameEnv) report(part byte, name string) *biz.Envelope {
	event := e.message(part)
	event.Session.ProductKey, event.Session.DeviceName = reportKey, reportDevice
	event.Message.Topic, event.Message.Payload = reportTopic, []byte(name)
	return event
}

func (e *frameEnv) submit(t *testing.T, part byte, names ...string) {
	t.Helper()
	for _, name := range names {
		require.Equal(t, biz.Queued, e.stream.Submit(t.Context(), e.report(part, name), e.done).Result)
	}
	synctest.Wait()
}

// seal 推进到封帧时刻，返回这一帧与它的首次发送。
func (e *frameEnv) seal(t *testing.T) (*sealedFrame, chan error) {
	t.Helper()
	e.clk.Advance(frameWait)
	synctest.Wait()
	require.Len(t, e.port.sealed, 1)
	f := <-e.port.sealed
	return f, <-f.sent
}

func (e *frameEnv) requireResults(t *testing.T, want biz.Result, n int) {
	t.Helper()
	synctest.Wait()
	require.Len(t, e.results, n)
	for range n {
		require.Equal(t, want, (<-e.results).Result)
	}
}

func (e *frameEnv) requireIdle(t *testing.T) {
	t.Helper()
	synctest.Wait()
	require.Empty(t, e.regular.node)
	require.Empty(t, e.unconfirmed.node)
	require.Zero(t, testutil.ToFloat64(e.metrics.Inflight))
}

// 整帧取得 PubAck 之前不能确认任何一条（模型 Frame 的 Early）。
func TestFrameAcksAfterCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := framing(t)
		s.submit(t, 1, "001", "002")
		s.stream.Immediate(t.Context(), biz.Ack{Result: biz.Denied}, s.done)
		require.Empty(t, s.port.sealed, "首条到达 10 ms 后才封帧")
		f, sent := s.seal(t)
		require.Equal(t, 1, f.partition)
		require.Equal(t, []string{"001", "002"}, f.names)
		synctest.Wait()
		require.Empty(t, s.results)
		require.Len(t, s.regular.node, 2, "名额按条数计算")
		sent <- nil
		synctest.Wait()
		require.Len(t, s.results, 3)
		require.Equal(t, biz.Committed, (<-s.results).Result)
		require.Equal(t, biz.Committed, (<-s.results).Result)
		require.Equal(t, biz.Denied, (<-s.results).Result, "同一连接按接收次序确认")
		require.Empty(t, s.sent, "不再写入 UPLINK")
		s.requireIdle(t)
	})
}

// 重试沿用原帧，不重新封帧，也不拆开重组（模型 Frame 的 Rebuild）。
func TestFrameRetriesSameFrame(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := framing(t)
		s.submit(t, 1, "001")
		f, sent := s.seal(t)
		for range 3 {
			sent <- errBus
			synctest.Wait()
			require.Empty(t, s.results)
			s.clk.Advance(s.cfg.RetryBackoff)
			synctest.Wait()
			require.Empty(t, s.port.sealed)
			sent = <-f.sent
		}
		sent <- nil
		s.requireResults(t, biz.Committed, 1)
		s.requireIdle(t)
	})
}

// 封帧期间到达的上报进入下一帧，不能随缓冲一起清掉（模型 Frame 的 Clear）。
func TestFrameKeepsArrivalsWhileSealing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := framing(t)
		s.port.blocked = make(chan struct{})
		s.submit(t, 1, "001")
		s.clk.Advance(frameWait)
		synctest.Wait()
		s.submit(t, 1, "002")
		close(s.port.blocked)
		synctest.Wait()
		first := <-s.port.sealed
		require.Equal(t, []string{"001"}, first.names)
		second, sent := s.seal(t)
		require.Equal(t, []string{"002"}, second.names)
		// 后一帧先完成时，同一连接仍按接收次序确认。
		sent <- nil
		synctest.Wait()
		require.Empty(t, s.results)
		(<-first.sent) <- nil
		s.requireResults(t, biz.Committed, 2)
		s.requireIdle(t)
	})
}

func TestFrameLimits(t *testing.T) {
	for name, tc := range map[string]struct{ size, count int }{
		"256 条":   {size: 3, count: frameEntries},
		"512 KiB": {size: 128 << 10, count: 4},
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := framing(t)
				s.port.size = tc.size
				for range tc.count {
					s.submit(t, 0, "001")
				}
				require.Len(t, s.port.sealed, 1, "达到上限立即封帧，不等 10 ms")
				f := <-s.port.sealed
				require.Len(t, f.names, tc.count)
				(<-f.sent) <- nil
				s.requireResults(t, biz.Committed, tc.count)
				s.requireIdle(t)
			})
		})
	}
}

func TestFrameDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := framing(t)
		s.submit(t, 1, "001", "002")
		_, sent := s.seal(t)
		s.clk.Advance(s.cfg.CommitTimeout)
		s.requireResults(t, biz.Unavailable, 2)
		require.Len(t, s.regular.node, 2, "尝试仍在途时名额不能归还")
		require.Equal(t, 1.0, testutil.ToFloat64(s.metrics.Frames.WithLabelValues("unavailable")))
		sent <- nil
		s.requireIdle(t)
		require.Empty(t, s.results, "迟到的确认不再应答")
	})
}

func TestFrameQoS0(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := framing(t)
		event := s.report(1, "001")
		event.Message.QoS = 0
		require.Equal(t, biz.Queued, s.FireAndForget(t.Context(), event).Result)
		synctest.Wait()
		s.submit(t, 1, "002")
		require.Len(t, s.unconfirmed.node, 1)
		require.Len(t, s.regular.node, 1)
		f, sent := s.seal(t)
		require.Equal(t, []string{"001", "002"}, f.names, "两种 QoS 合在同一帧")
		sent <- errBus
		synctest.Wait()
		s.clk.Advance(s.cfg.CommitTimeout)
		s.requireResults(t, biz.Unavailable, 1)
		require.Equal(t, 1.0, testutil.ToFloat64(s.metrics.Uplink.WithLabelValues("0", "unavailable")))
		require.Equal(t, 1.0, testutil.ToFloat64(s.metrics.Uplink.WithLabelValues("1", "unavailable")))
		s.requireIdle(t)
	})
}

func TestFrameSealFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := framing(t)
		s.port.broken = errBus
		s.submit(t, 1, "001")
		s.clk.Advance(frameWait)
		s.requireResults(t, biz.Unavailable, 1)
		s.requireIdle(t)
	})
}

// 不属于遥测日志的上行、关闭的分区和无法入帧的信封都走 UPLINK，每条仍恰好应答一次。
func TestFrameFallback(t *testing.T) {
	for name, change := range map[string]func(*frameEnv, *biz.Envelope){
		"分区关闭": func(s *frameEnv, _ *biz.Envelope) { s.parts.SetFraming(1, false) },
		"透传": func(_ *frameEnv, e *biz.Envelope) {
			e.Message.Topic = "/sys/" + reportKey + "/" + reportDevice + "/thing/model/up_raw"
		},
		"自定义 Topic": func(_ *frameEnv, e *biz.Envelope) {
			e.Message.Topic = "/" + reportKey + "/" + reportDevice + "/user/data"
		},
		"指令应答": func(_ *frameEnv, e *biz.Envelope) {
			e.Message.Topic = "/sys/" + reportKey + "/" + reportDevice + "/thing/property/set_reply"
		},
		"其他设备":  func(_ *frameEnv, e *biz.Envelope) { e.Session.DeviceName = "device-2" },
		"校验失败":  func(s *frameEnv, _ *biz.Envelope) { s.port.invalid = biz.ErrInvalidEnvelope },
		"单条过长":  func(s *frameEnv, _ *biz.Envelope) { s.port.size = entryBytes },
		"未启用功能": func(s *frameEnv, _ *biz.Envelope) { s.frames = nil },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := framing(t)
				event := s.report(1, "001")
				change(s, event)
				require.Equal(t, biz.Queued, s.stream.Submit(t.Context(), event, s.done).Result)
				w := <-s.sent
				require.Same(t, event, w.envelope)
				w.finish <- nil
				s.requireResults(t, biz.Committed, 1)
				require.Empty(t, s.port.sealed)
				s.requireIdle(t)
			})
		})
	}
}

func TestFrameSkipsSynchronousCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := framing(t)
		event := s.report(1, "001")
		event.Message.QoS = 2
		go func() { s.done(s.Commit(t.Context(), event)) }()
		(<-s.sent).finish <- nil
		s.requireResults(t, biz.Committed, 1)
		require.Empty(t, s.port.sealed, "QoS2 与遗嘱在读循环内同步提交，不攒帧")
	})
}

// 写不动的连接不能挡住同一帧中其他连接的确认。
func TestFrameIsolatesSlowConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := framing(t)
		slow, gate := s.NewStream(), make(chan struct{})
		stuck := func(biz.Ack) { <-gate }
		require.Equal(t, biz.Queued, slow.Submit(t.Context(), s.report(1, "001"), stuck).Result)
		synctest.Wait()
		s.submit(t, 1, "002")
		_, sent := s.seal(t)
		sent <- nil
		s.requireResults(t, biz.Committed, 1)
		s.requireIdle(t)
		close(gate)
		require.NoError(t, slow.Drain(t.Context()))
	})
}

// 节点关闭时缓冲中的上报照常封帧发出，并等到首次尝试的结果。
func TestFrameFlushesOnStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := framing(t)
		event := s.report(1, "001")
		event.Message.QoS = 0
		require.Equal(t, biz.Queued, s.FireAndForget(t.Context(), event).Result)
		s.submit(t, 2, "002")
		stopped := make(chan struct{})
		go func() { s.tasks.Stop(); close(stopped) }()
		synctest.Wait()
		require.Len(t, s.port.sealed, 2)
		for range 2 {
			f := <-s.port.sealed
			outcome := map[int]error{1: nil, 2: errBus}[f.partition]
			select {
			case <-stopped:
				t.Fatal("还没有结果就已停止")
			default:
			}
			(<-f.sent) <- outcome
		}
		<-stopped
		require.Equal(t, 1.0, testutil.ToFloat64(s.metrics.Uplink.WithLabelValues("0", "committed")))
		s.requireResults(t, biz.Unavailable, 1)
		s.requireIdle(t)
		// 关闭之后到达的上报不再入帧，每条仍恰好应答一次。
		for range 20 {
			if ack := s.stream.Submit(t.Context(), s.report(1, "003"), s.done); ack.Result == biz.Queued {
				synctest.Wait()
				require.Len(t, s.results, 1)
				require.NotEqual(t, biz.Committed, (<-s.results).Result)
			}
		}
		require.Empty(t, s.port.sealed)
	})
}

// 两条路径写入不同的流。任一停顿都拒绝新连接，但互相的成功和在途不能当作恢复或探测。
func TestFrameStallIsSeparate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := framing(t)
		parts := s.parts
		stalled := func() float64 { parts.Tick(); return testutil.ToFloat64(s.metrics.Stalled.WithLabelValues("1")) }

		parts.Observe(1, errBus)
		s.clk.Advance(5 * time.Second)
		parts.observe(1, framed, nil)
		require.Equal(t, 1.0, stalled(), "遥测日志提交成功不说明 UPLINK 已恢复")
		s.submit(t, 1, "001")
		release, ok := parts.Reserve(1)
		require.True(t, ok, "在途的帧不能证明 UPLINK 恢复，仍要放行探测连接")
		release()
		_, sent := s.seal(t)
		sent <- nil
		s.requireResults(t, biz.Committed, 1)
		parts.Observe(1, nil)
		require.Zero(t, stalled())

		parts.observe(1, framed, errBus)
		s.clk.Advance(5 * time.Second)
		require.Equal(t, 1.0, stalled())
		s.submit(t, 1, "002")
		_, ok = parts.Reserve(1)
		require.False(t, ok)
		_, sent = s.seal(t)
		s.clk.Advance(s.cfg.AttemptTimeout)
		s.requireResults(t, biz.Unavailable, 1)
		require.Zero(t, parts.states[1].inflight[direct])

		// 关闭开关后不会再有帧来证明恢复，必须立即解除，迟到的失败也不能重新置位。
		parts.SetFraming(1, false)
		require.Zero(t, stalled())
		sent <- errBus
		s.requireIdle(t)
		s.clk.Advance(5 * time.Second)
		require.Zero(t, stalled())
		release, ok = parts.Reserve(1)
		require.True(t, ok)
		release()
	})
}

func TestTelemetryReport(t *testing.T) {
	s := biz.Session{Device: biz.Device{Key: biz.Key{ProductKey: reportKey, DeviceName: reportDevice}}}
	base := "/sys/" + reportKey + "/" + reportDevice + "/thing/"
	for name, want := range map[string]bool{
		"property/post": true, "event/overheat/post": true, "batch/post": true,
		"property/post_reply": false, "property/set_reply": false, "pack/post": false,
		"history/post": false, "model/up_raw": false, "log/post": false,
	} {
		event := biz.NewEnvelope(s, biz.PublishEvent, time.Unix(1, 0))
		event.Message.Topic = base + name
		t.Run(name, func(t *testing.T) { require.Equal(t, want, telemetryReport(event)) })
	}
}
