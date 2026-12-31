package publisher

import (
	"context"
	"errors"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/linxin2429/Starling/pkg/clock"
	framelog "github.com/linxin2429/Starling/pkg/mq/telemetry"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

const (
	switchInterval = 2 * time.Second
	switchTimeout  = time.Second
)

// SwitchReader 读取遥测日志的开关，由 telemetry.State 实现。
type SwitchReader interface {
	Switch(ctx context.Context) (framelog.Switch, uint64, error)
}

// Switch 定期读取开关，并把各分区的结果交给提交路径。
//
// 没有设置过、KV 不存在时视为关闭。读取失败时沿用上次的结果：两条路径都在取得 PubAck 后才确认设备，
// 沿用不会丢数据，而 KV 切主时逐节点退回 UPLINK 会使流量来回切换。代价是读不到 KV 的节点不会响应关闭，
// 由 telemetry_switch_age_seconds 反映。启动后还没有读到过时保持关闭。
type Switch struct {
	source     SwitchReader
	partitions int
	apply      func(partition int, on bool)
	clock      clock.Clock
	log        *telemetry.Logger
	metrics    *telemetry.Metrics
	read       time.Time
}

// NewSwitch 创建全部关闭的开关。
func NewSwitch(source SwitchReader, partitions int, apply func(partition int, on bool), clk clock.Clock,
	log *telemetry.Logger, m *telemetry.Metrics,
) *Switch {
	return &Switch{
		source: source, partitions: partitions, apply: apply, clock: clk, log: log, metrics: m, read: clk.Now(),
	}
}

// Run 定期读取直到 ctx 取消。
func (s *Switch) Run(ctx context.Context) error {
	tick := s.clock.NewTicker(switchInterval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C():
			s.Refresh(ctx)
		}
	}
}

// Refresh 读取一次。与 Run 不得并发调用。
func (s *Switch) Refresh(ctx context.Context) {
	call, cancel := context.WithTimeout(ctx, switchTimeout)
	defer cancel()
	value, _, err := s.source.Switch(call)
	if errors.Is(err, framelog.ErrUnregistered) || errors.Is(err, jetstream.ErrStreamNotFound) {
		value, err = framelog.Switch{}, nil
	}
	if err != nil {
		if ctx.Err() == nil {
			s.log.Failure(ctx, "telemetry_switch", err)
		}
		s.metrics.SwitchAge.Set(s.clock.Since(s.read).Seconds())
		return
	}
	s.read = s.clock.Now()
	s.metrics.SwitchAge.Set(0)
	on := make([]bool, s.partitions)
	count := 0
	for _, p := range value.Partitions {
		if p >= 0 && p < s.partitions && !on[p] {
			on[p] = true
			count++
		}
	}
	for p, enabled := range on {
		s.apply(p, enabled)
	}
	s.metrics.FramingPartitions.Set(float64(count))
}
