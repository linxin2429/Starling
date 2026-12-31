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
	stream, durable               string
	pending, attempts, ackSeconds int
	filters                       []string
}

const dataWriter = "data-writer-tdengine"

func (p Plan) bindings() ([]binding, error) {
	groups, err := parseGroups(p.P3.SinkGroups)
	if err != nil {
		return nil, err
	}
	rows := []binding{
		{mq.StreamTimers, "rule-timer", 4096, 5, 30, []string{mq.TimerSubject("rule", ">")}},
		{mq.StreamDomain, "rule-alarm", 1024, 5, 30, []string{mq.DomainSubject("alarm", "instance", "changed")}},
		{
			mq.StreamDomain, "rule-security", 1024, 5, 30,
			[]string{
				mq.DomainSubject("iam", "security", "sampled"),
				mq.DomainSubject("device", "security", "sampled"),
				mq.DomainSubject("pki", "security", "sampled"),
			},
		},
		{mq.StreamDomain, "rule-notify", 1024, 5, 30, []string{mq.DomainSubject("notify", "delivery", "changed")}},
		{mq.StreamTasks, "rule-task-publish", 512, 5, 30, []string{mq.TaskSubject("rule", "publish")}},
		{mq.StreamTasks, "rule-task-recompute", 512, 5, 30, []string{mq.TaskSubject("rule", "recompute")}},
		{mq.StreamSub, "rule-sub-index", 4096, 5, 30, []string{mq.SubFilter()}},
		{mq.StreamTimers, "alarm-timer", 1024, 5, 30, []string{mq.TimerSubject("alarm", ">")}},
		{mq.StreamDomain, "alarm-notify", 1024, 5, 30, []string{mq.DomainSubject("notify", "delivery", "changed")}},
		{mq.StreamTasks, "alarm-task-export", 32, 5, 180, []string{mq.TaskSubject("alarm", "export")}},
		{mq.StreamNotify, "notify-send", 1024, 5, 30, []string{mq.NotifyRequestFilter()}},
		{mq.StreamTimers, "notify-timer", 32, 5, 30, []string{mq.TimerSubject("notify", "orphan_check")}},
		{mq.StreamRuleExec, "data-rule-exec", 8192, 8, 60, []string{mq.RuleExecFilter()}},
		{mq.StreamIngestReceipts, "data-ingest-receipt", 2048, 8, 30, []string{mq.IngestReceiptFilter()}},
		{mq.StreamTimers, "data-timer", 128, 5, 30, []string{mq.TimerSubject("data", ">")}},
		{mq.StreamTasks, "data-task-export", 32, 5, 180, []string{mq.TaskSubject("data", "export")}},
	}
	for _, stream := range mq.EventsStreamNames(p.Partitions) {
		rows = append(rows, binding{stream, dataWriter, 6512, 8, 60, []string{mq.EventsFilter()}},
			binding{stream, "data-writer-latest", 2560, 8, 30, []string{mq.EventTypeFilter(mq.EventTypeProp)}},
			binding{stream, "rule-eval", 4096, 5, 30, []string{mq.EventsFilter()}})
	}
	rows = append(rows, p.telemetryBindings()...)
	for _, g := range groups {
		rows = append(rows, binding{
			mq.StreamSink + "_" + g.name, "rule-sink-" + g.name,
			4096, 5, 30,
			[]string{mq.SinkFilter()},
		})
	}
	return rows, nil
}

func (b binding) config() jetstream.ConsumerConfig {
	return jetstream.ConsumerConfig{
		Durable: b.durable, FilterSubjects: b.filters,
		AckPolicy: jetstream.AckExplicitPolicy, DeliverPolicy: jetstream.DeliverAllPolicy,
		AckWait: time.Duration(b.ackSeconds) * time.Second, MaxDeliver: b.attempts, MaxAckPending: b.pending,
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

func (b binding) ensure(ctx context.Context, js jetstream.JetStream, create bool) error {
	c, err := js.Consumer(ctx, b.stream, b.durable)
	want := b.config()
	if create && errors.Is(err, jetstream.ErrConsumerNotFound) {
		c, err = js.CreateConsumer(ctx, b.stream, want)
	}
	if err != nil {
		return fmt.Errorf("读取或预建消费者: %w", err)
	}
	info := c.CachedInfo()
	got := info.Config
	if err := validateSettings(info, &want); err != nil {
		return err
	}
	if matchFilters(&got, b.filters) {
		return nil
	}
	// 只允许在封流、已排空、首次建立基线期间原地扩展 P2 writer 的三个精确过滤。
	legacy := []string{
		mq.EventTypeFilter(mq.EventTypeProp),
		mq.EventTypeFilter(mq.EventTypeEvent), mq.EventTypeFilter(mq.EventTypeStatus),
	}
	if !create || b.durable != dataWriter || !matchFilters(&got, legacy) ||
		info.NumAckPending != 0 || info.NumPending != 0 || info.NumWaiting != 0 {
		return errors.New("消费者过滤不符或旧 writer 未停稳")
	}
	got.FilterSubject, got.FilterSubjects = "", b.filters
	if _, err := js.UpdateConsumer(ctx, b.stream, got); err != nil {
		return fmt.Errorf("扩展原有 writer 过滤: %w", err)
	}
	return nil
}

func (p Plan) consumers(ctx context.Context, js jetstream.JetStream, create bool) error {
	rows, err := p.bindings()
	if err != nil {
		return err
	}
	for _, row := range rows {
		if err := row.ensure(ctx, js, create); err != nil {
			return fmt.Errorf("natsinit: %s/%s: %w", row.stream, row.durable, err)
		}
	}
	return nil
}

func validateSettings(info *jetstream.ConsumerInfo, want *jetstream.ConsumerConfig) error {
	got := &info.Config
	if err := validateMode(info); err != nil {
		return err
	}
	if got.Durable != want.Durable || got.AckPolicy != want.AckPolicy || got.DeliverPolicy != want.DeliverPolicy ||
		got.MaxDeliver != want.MaxDeliver || got.AckWait != want.AckWait || got.MaxAckPending != want.MaxAckPending ||
		got.InactiveThreshold != 0 || len(got.BackOff) != 0 || got.HeadersOnly {
		return errors.New("消费者投递、确认或保留参数不符")
	}
	return nil
}

// reconcileBindings 已激活时先核实所有关键兴趣。允许停发后扩展新转发组或启用遥测日志，
// 已投递过的队列丢失消费位置时保持失败，不能自动还原为零。
func (p Plan) reconcileBindings(ctx context.Context, js jetstream.JetStream, apply bool) error {
	rows, err := p.bindings()
	if err != nil {
		return err
	}
	for _, row := range rows {
		create := false
		if expandable(row.stream) {
			stream, err := js.Stream(ctx, row.stream)
			if !apply && errors.Is(err, jetstream.ErrStreamNotFound) {
				continue
			}
			if err != nil {
				return fmt.Errorf("natsinit: 核对新增的流: %w", err)
			}
			create = stream.CachedInfo().State.LastSeq == 0
			if create && !apply {
				continue
			}
		} else if apply {
			continue
		}
		if err := row.ensure(ctx, js, create); err != nil {
			return fmt.Errorf("natsinit: %s/%s: %w", row.stream, row.durable, err)
		}
	}
	return nil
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
