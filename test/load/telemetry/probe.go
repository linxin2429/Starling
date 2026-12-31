// Package telemetry 测量遥测日志的读者时延与整体停顿，用于遥测日志设计要求的跨主机复测。
// Prometheus 每 15 秒抓取一次，看不到几百毫秒的停顿，因此直接读取标准化日志。
package telemetry

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/telemetry"
)

const (
	// 通过标准取自遥测日志手册的复测一节。
	maxLatency = 150 * time.Millisecond
	maxStall   = 250 * time.Millisecond

	latencyBuckets = 10_000 // 每格 1 ms，更长的归入末格
	keptStalls     = 100
	batchFrames    = 64
	batchBytes     = 8 << 20
)

// Stall 是全部分区都没有新帧到达的一段时间。
type Stall struct {
	At       time.Time `json:"at"`
	Duration float64   `json:"duration_ms"`
}

// Report 是一次测量的结果，时延单位为毫秒。
type Report struct {
	Start        time.Time `json:"start"`
	Seconds      float64   `json:"seconds"`
	Frames       int64     `json:"frames"`
	Records      int64     `json:"records"`
	Bytes        int64     `json:"bytes"` // 压缩后的帧长度合计，不含消息头
	RecordRate   float64   `json:"records_per_second"`
	FrameRecords float64   `json:"records_per_frame"`
	RecordBytes  float64   `json:"bytes_per_record"`
	P50          int       `json:"latency_p50_ms"`
	P99          int       `json:"latency_p99_ms"`
	MaxLatency   float64   `json:"latency_max_ms"`
	MaxStall     float64   `json:"stall_max_ms"`
	Stalls       []Stall   `json:"stalls"`       // 超过标准的停顿，最多保留前 100 次
	StallCount   int       `json:"stall_count"`  // 超过标准的停顿总次数
	Quiet        []int     `json:"quiet"`        // 没有收到任何帧的分区
	ClockSkew    int64     `json:"future_count"` // 到达早于接收时刻的条数，不为 0 说明主机时钟没有对齐
}

// Verdict 核对复测标准。负载不足或时钟没有对齐时结果不可用，返回的错误说明原因。
func (r *Report) Verdict(rate float64) error {
	var errs []error
	if r.RecordRate < rate {
		errs = append(errs, fmt.Errorf("负载不足：每秒 %.0f 条，要求 %.0f 条", r.RecordRate, rate))
	}
	if len(r.Quiet) > 0 {
		errs = append(errs, fmt.Errorf("分区 %v 没有数据", r.Quiet))
	}
	if r.ClockSkew > 0 {
		errs = append(errs, fmt.Errorf("%d 条的到达早于接收时刻，主机时钟没有对齐", r.ClockSkew))
	}
	if limit := int(maxLatency / time.Millisecond); r.P99 >= limit {
		errs = append(errs, fmt.Errorf("到读者的 P99 为 %d ms，要求低于 %d ms", r.P99, limit))
	}
	if r.StallCount > 0 {
		errs = append(errs, fmt.Errorf("有 %d 次整体停顿超过 %s，最长 %.0f ms", r.StallCount, maxStall, r.MaxStall))
	}
	return errors.Join(errs...)
}

// meter 汇总各分区的到达情况。
type meter struct {
	mu      sync.Mutex
	last    time.Time // 任一分区最近一次收到帧，起点为开始测量的时刻
	latency [latencyBuckets + 1]int64
	seen    []bool
	report  Report
}

func newMeter(partitions int, now time.Time) *meter {
	return &meter{last: now, seen: make([]bool, partitions), report: Report{Start: now}}
}

// frame 记录一帧。received 是帧内各条上报的接收时刻。
func (m *meter) frame(p int, at time.Time, size int, received []time.Time) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.gap(at)
	m.seen[p] = true
	r := &m.report
	r.Frames++
	r.Records += int64(len(received))
	r.Bytes += int64(size)
	for _, t := range received {
		d := at.Sub(t)
		if d < 0 {
			r.ClockSkew++
			d = 0
		}
		r.MaxLatency = max(r.MaxLatency, milliseconds(d))
		m.latency[min(int(d/time.Millisecond), latencyBuckets)]++
	}
}

// gap 更新停顿。各分区并行到达，取得锁的次序可能与时刻的次序相反，不能回退。
func (m *meter) gap(at time.Time) {
	d := at.Sub(m.last)
	if d <= 0 {
		return
	}
	r := &m.report
	r.MaxStall = max(r.MaxStall, milliseconds(d))
	if d > maxStall {
		r.StallCount++
		if len(r.Stalls) < keptStalls {
			r.Stalls = append(r.Stalls, Stall{m.last, milliseconds(d)})
		}
	}
	m.last = at
}

// finish 结束测量。末尾没有等到新帧的时间同样计入停顿。
func (m *meter) finish(at time.Time) Report {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.gap(at)
	r := m.report
	r.Seconds = at.Sub(r.Start).Seconds()
	r.P50, r.P99 = m.percentile(0.5), m.percentile(0.99)
	if r.Seconds > 0 {
		r.RecordRate = float64(r.Records) / r.Seconds
	}
	if r.Records > 0 {
		r.RecordBytes = float64(r.Bytes) / float64(r.Records)
		r.FrameRecords = float64(r.Records) / float64(r.Frames)
	}
	for p, ok := range m.seen {
		if !ok {
			r.Quiet = append(r.Quiet, p)
		}
	}
	return r
}

// percentile 返回分位数所在格的上沿，不低估时延。
func (m *meter) percentile(q float64) int {
	rank := int64(math.Ceil(q * float64(m.report.Records)))
	var sum int64
	for i := range m.latency {
		if sum += m.latency[i]; rank > 0 && sum >= rank {
			return i + 1
		}
	}
	return 0
}

func milliseconds(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }

// Measure 从当前末尾开始读取全部分区，持续 d 后返回结果。只读取，不登记位置，也不影响裁剪。
func Measure(ctx context.Context, log *telemetry.Log, clk clock.Clock, d time.Duration) (Report, error) {
	followers := make([]*telemetry.Follower, log.Partitions())
	defer func() {
		for _, f := range followers {
			if f != nil {
				f.Close()
			}
		}
	}()
	for p := range followers {
		b, err := log.Bounds(ctx, mq.StreamTelemetry, p)
		if err != nil {
			return Report{}, err
		}
		if followers[p], err = log.Follow(ctx, mq.StreamTelemetry, p, b.Last); err != nil {
			return Report{}, err
		}
	}
	start := clk.Now()
	m, end := newMeter(len(followers), start), start.Add(d)
	g, ctx := errgroup.WithContext(ctx)
	for p, f := range followers {
		g.Go(func() error {
			return follow(ctx, f, clk, end, func(at time.Time, size int, received []time.Time) {
				m.frame(p, at, size, received)
			})
		})
	}
	err := g.Wait()
	return m.finish(clk.Now()), err
}

func follow(
	ctx context.Context, f *telemetry.Follower, clk clock.Clock, end time.Time,
	record func(at time.Time, size int, received []time.Time),
) error {
	timer := clk.NewTimer(end.Sub(clk.Now()))
	defer timer.Stop()
	for clk.Now().Before(end) {
		msgs, err := f.Next(ctx, timer.C(), batchFrames, batchBytes)
		if err != nil {
			return err
		}
		at := clk.Now()
		for i := range msgs {
			received, err := receiveTimes(&msgs[i])
			if err != nil {
				return err
			}
			record(at, len(msgs[i].Data), received)
		}
	}
	return nil
}

func receiveTimes(m *telemetry.Message) ([]time.Time, error) {
	frame, err := telemetry.DecodeFrame(&m.Message)
	if err != nil {
		return nil, fmt.Errorf("帧 %d: %w", m.Sequence, err)
	}
	out := make([]time.Time, 0, len(frame.GetRecords()))
	for _, r := range frame.GetRecords() {
		var event eventv1.DeviceEvent
		if err := proto.Unmarshal(r.GetEvent(), &event); err != nil {
			return nil, fmt.Errorf("帧 %d: %w", m.Sequence, err)
		}
		if event.GetReceiveTime().CheckValid() != nil {
			return nil, fmt.Errorf("帧 %d 的记录缺少接收时刻", m.Sequence)
		}
		out = append(out, event.GetReceiveTime().AsTime())
	}
	return out, nil
}
