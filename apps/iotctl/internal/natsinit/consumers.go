package natsinit

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/linxin2429/Starling/pkg/mq"
)

// binding 是跨服务契约 §4 的服务端消费参数。发布者启用前必须先建立 Interest。
type binding struct {
	stream, durable     string
	pending, ackSeconds int
	filters             []string
}

const (
	dataWriter   = "data-writer-tdengine"
	ruleSecurity = "rule-security"
)

func p3SecurityFilters() []string {
	return []string{
		mq.DomainSubject("iam", "security", "sampled"),
		mq.DomainSubject("device", "security", "sampled"),
		mq.DomainSubject("pki", "security", "sampled"),
	}
}

func (p Plan) bindings() ([]binding, error) {
	groups, err := parseGroups(p.P3.SinkGroups)
	if err != nil {
		return nil, err
	}
	rows := []binding{
		{mq.StreamTimers, "rule-timer", 4096, 30, []string{mq.TimerSubject("rule", ">")}},
		{mq.StreamDomain, "rule-alarm", 1024, 30, []string{mq.DomainSubject("alarm", "instance", "changed")}},
		{
			mq.StreamDomain, ruleSecurity, 1024, 30,
			append(p3SecurityFilters(), mq.DomainSubject("data", "security", "sampled")),
		},
		{mq.StreamDomain, "rule-notify", 1024, 30, []string{mq.DomainSubject("notify", "delivery", "changed")}},
		{mq.StreamTasks, "rule-task-publish", 512, 30, []string{mq.TaskSubject("rule", "publish")}},
		{mq.StreamTasks, "rule-task-recompute", 512, 30, []string{mq.TaskSubject("rule", "recompute")}},
		{mq.StreamSub, "rule-sub-index", 4096, 30, []string{mq.SubFilter()}},
		{mq.StreamTimers, "alarm-timer", 1024, 30, []string{mq.TimerSubject("alarm", ">")}},
		{mq.StreamDomain, "alarm-notify", 1024, 30, []string{mq.DomainSubject("notify", "delivery", "changed")}},
		{mq.StreamTasks, "alarm-task-export", 32, 180, []string{mq.TaskSubject("alarm", "export")}},
		{mq.StreamNotify, "notify-send", 1024, 30, []string{mq.NotifyRequestFilter()}},
		{mq.StreamTimers, "notify-timer", 32, 30, []string{mq.TimerSubject("notify", "orphan_check")}},
		{mq.StreamRuleExec, "data-rule-exec", 8192, 60, []string{mq.RuleExecFilter()}},
		{mq.StreamIngestReceipts, "data-ingest-receipt", 2048, 30, []string{mq.IngestReceiptFilter()}},
		{mq.StreamTimers, "data-timer", 128, 30, []string{mq.TimerSubject("data", ">")}},
		{mq.StreamTasks, "data-task-export", 32, 180, []string{mq.TaskSubject("data", "export")}},
	}
	for _, stream := range mq.EventsStreamNames(p.Partitions) {
		rows = append(rows, binding{stream, dataWriter, 6512, 60, []string{mq.EventsFilter()}},
			binding{stream, "data-writer-latest", 2560, 30, []string{mq.EventTypeFilter(mq.EventTypeProp)}},
			binding{stream, "rule-eval", 4096, 30, []string{mq.EventsFilter()}})
	}
	rows = append(rows, p.telemetryBindings()...)
	for _, g := range groups {
		rows = append(rows, binding{
			mq.StreamSink + "_" + g.name, "rule-sink-" + g.name,
			4096, 30,
			[]string{mq.SinkFilter()},
		})
	}
	return rows, nil
}

func (b binding) config() jetstream.ConsumerConfig {
	return jetstream.ConsumerConfig{
		Durable: b.durable, FilterSubjects: b.filters,
		AckPolicy: jetstream.AckExplicitPolicy, DeliverPolicy: jetstream.DeliverAllPolicy,
		AckWait: time.Duration(b.ackSeconds) * time.Second, MaxDeliver: mq.ServerMaxDeliver, MaxAckPending: b.pending,
	}
}

func matchFilters(c *jetstream.ConsumerConfig, expected []string) bool {
	got := slices.Clone(c.FilterSubjects)
	if c.FilterSubject != "" {
		got = append(got, c.FilterSubject)
	}
	slices.Sort(got)
	want := slices.Clone(expected)
	slices.Sort(want)
	return slices.Equal(got, want)
}

// create 只允许首次建订阅。已登记消费者只可按原身份更新，二者都没有时只读，返回读到或更新后的配置。
func (b binding) ensure(
	ctx context.Context, js jetstream.JetStream, create bool, active *topology,
) (*jetstream.ConsumerInfo, error) {
	c, err := js.Consumer(ctx, b.stream, b.durable)
	want := b.config()
	if create && errors.Is(err, jetstream.ErrConsumerNotFound) {
		c, err = js.CreateConsumer(ctx, b.stream, want)
	}
	if err != nil {
		return nil, fmt.Errorf("读取或预建消费者: %w", err)
	}
	info := c.CachedInfo()
	if active != nil {
		if err := active.match(b.stream+"/"+b.durable, info.Created, false); err != nil {
			return nil, err
		}
	}
	if err := validateSettings(info, &want); err != nil {
		return nil, err
	}
	if create || active != nil {
		if info, err = b.liftLimit(ctx, js, info); err != nil {
			return nil, err
		}
	}
	return info, b.ensureFilters(ctx, js, info, create, active != nil)
}

// liftLimit 原地取消旧版设置的服务端投递上限，不影响投递位置和在途消息（ADR-0084）。
func (b binding) liftLimit(
	ctx context.Context, js jetstream.JetStream, info *jetstream.ConsumerInfo,
) (*jetstream.ConsumerInfo, error) {
	if info.Config.MaxDeliver == mq.ServerMaxDeliver {
		return info, nil
	}
	cfg := info.Config
	cfg.MaxDeliver = mq.ServerMaxDeliver
	updated, err := js.UpdateConsumer(ctx, b.stream, cfg)
	if err != nil {
		return nil, fmt.Errorf("取消服务端投递上限: %w", err)
	}
	return updated.CachedInfo(), nil
}

func (b binding) ensureFilters(
	ctx context.Context, js jetstream.JetStream, info *jetstream.ConsumerInfo, create, upgrade bool,
) error {
	got := info.Config
	if matchFilters(&got, b.filters) {
		return nil
	}
	if b.durable == ruleSecurity && matchFilters(&got, p3SecurityFilters()) {
		// 旧版 rule-eval 重启会重新写回三项，预检和 status 继续兼容。
		if !create && !upgrade {
			return nil
		}
	} else if !create || !b.idleWriter(info) {
		return errors.New("消费者过滤不符或旧 writer 未停稳")
	}
	got.FilterSubject, got.FilterSubjects = "", b.filters
	updated, err := js.UpdateConsumer(ctx, b.stream, got)
	if err != nil {
		return fmt.Errorf("扩展原有消费者过滤: %w", err)
	}
	result := updated.CachedInfo()
	if !info.Created.Equal(result.Created) || !matchFilters(&result.Config, b.filters) {
		return errors.New("扩展后消费者身份或过滤不符")
	}
	return nil
}

// 只允许在封流、已排空、首次建立基线期间原地扩展 P2 writer 的三个精确过滤。
func (b binding) idleWriter(info *jetstream.ConsumerInfo) bool {
	legacy := []string{
		mq.EventTypeFilter(mq.EventTypeProp),
		mq.EventTypeFilter(mq.EventTypeEvent), mq.EventTypeFilter(mq.EventTypeStatus),
	}
	return b.durable == dataWriter && matchFilters(&info.Config, legacy) &&
		info.NumAckPending == 0 && info.NumPending == 0 && info.NumWaiting == 0
}

func (p Plan) consumers(ctx context.Context, js jetstream.JetStream, create bool) error {
	rows, err := p.bindings()
	if err != nil {
		return err
	}
	for _, row := range rows {
		info, err := row.ensure(ctx, js, create, nil)
		if err == nil && info.Config.MaxDeliver != mq.ServerMaxDeliver {
			err = fmt.Errorf("服务端投递上限为 %d，须重新执行 nats init 取消", info.Config.MaxDeliver)
		}
		if err != nil {
			return fmt.Errorf("natsinit: %s/%s: %w", row.stream, row.durable, err)
		}
	}
	return nil
}

// validateSettings 不比较服务端投递上限。旧版的上限由初始化原地取消，预检不能因此拒绝升级。
func validateSettings(info *jetstream.ConsumerInfo, want *jetstream.ConsumerConfig) error {
	got := &info.Config
	if err := validateMode(info); err != nil {
		return err
	}
	if got.Durable != want.Durable || got.AckPolicy != want.AckPolicy || got.DeliverPolicy != want.DeliverPolicy ||
		got.AckWait != want.AckWait || got.MaxAckPending != want.MaxAckPending ||
		got.InactiveThreshold != 0 || len(got.BackOff) != 0 || got.HeadersOnly {
		return errors.New("消费者投递、确认或保留参数不符")
	}
	return nil
}

// reconcileBindings 已激活时先核实所有关键兴趣。安全过滤可原地扩展，新转发组与遥测日志须在停发时扩展。
// 已投递过的队列丢失消费位置时保持失败，不能自动还原为零。
func (p Plan) reconcileBindings(ctx context.Context, js jetstream.JetStream, apply bool) error {
	rows, err := p.bindings()
	if err != nil {
		return err
	}
	var state *topology
	if apply {
		active, err := p.loadTopology(commitExpansion)
		if err != nil {
			return err
		}
		state = &active
	}
	for _, row := range rows {
		if err := reconcileBinding(ctx, js, row, state); err != nil {
			return fmt.Errorf("natsinit: %s/%s: %w", row.stream, row.durable, err)
		}
	}
	return nil
}

// reconcileBinding 的 state 为空时只读。
func reconcileBinding(ctx context.Context, js jetstream.JetStream, row binding, state *topology) error {
	create := false
	if expandable(row.stream) {
		stream, err := js.Stream(ctx, row.stream)
		if state == nil && errors.Is(err, jetstream.ErrStreamNotFound) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("核对新增的流: %w", err)
		}
		create = stream.CachedInfo().State.LastSeq == 0
		if create && state == nil {
			return nil
		}
		// 新增的流尚未登记身份，由随后的 commitExpansion 核对。
		if create {
			state = nil
		}
	}
	_, err := row.ensure(ctx, js, create, state)
	return err
}

func validateMode(info *jetstream.ConsumerInfo) error {
	got := &info.Config
	if info.Paused || got.PauseUntil != nil && !got.PauseUntil.IsZero() {
		return errors.New("消费者存在暂停配置")
	}
	if got.DeliverSubject != "" || got.DeliverGroup != "" || got.MemoryStorage ||
		got.ReplayPolicy != jetstream.ReplayInstantPolicy {
		return errors.New("消费者未按持久拉取模式即时投递")
	}
	return nil
}
