package pipeline

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"uuid"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/test/internal/p3check"
)

type duplicate struct {
	at  time.Time
	msg *nats.Msg
}

type source struct {
	stream string
	seq    uint64
	msg    *nats.Msg
}

type durable struct {
	name       string
	filters    map[string][]string
	candidates []source
	last       map[string]uint64
}

func matches(subject, pattern string) bool {
	if pattern == "" {
		return true
	}
	actual, filter := strings.Split(subject, "."), strings.Split(pattern, ".")
	for i, f := range filter {
		if i >= len(actual) {
			return false
		}
		if f == ">" {
			return i == len(filter)-1
		}
		if f != "*" && f != actual[i] {
			return false
		}
	}
	return len(actual) == len(filter)
}

func (d *durable) accepts(stream, subject string) bool {
	filters, ok := d.filters[stream]
	return ok && (len(filters) == 0 || slices.ContainsFunc(filters, func(filter string) bool {
		return matches(subject, filter)
	}))
}

// SIM-6 在原设备输入和定时器上核对每项登记。P3 的业务定时器独立验收，
// 禁止采集平台巡检、处理凭证、通知和转发动作充当重放样本。
func replayPlan() map[string]map[string]p3check.Consumer {
	all := p3check.Consumers(partitions, nil, nil)
	replay := map[string]map[string]p3check.Consumer{mq.StreamTimers: all[mq.StreamTimers]}
	for _, name := range slices.Concat(mq.UplinkStreamNames(partitions), mq.EventsStreamNames(partitions)) {
		replay[name] = all[name]
	}
	return replay
}

// needsSample 报告消费者是否须有重复投递样本。其余消费者只核对配置：SIM-6 不产生其他服务的业务定时器，
// 也不产生设备请求，请求的重投由 device 的集成测试验收。
func needsSample(stream, name string, spec p3check.Consumer) bool {
	if stream == mq.StreamTimers {
		return name == "processor-timer" || name == "command-timer"
	}
	return slices.ContainsFunc(spec.Filters, func(filter string) bool {
		return !strings.HasPrefix(filter, "iot.evt.*.req.")
	})
}

func (b bus) consumers(ctx context.Context) ([]*durable, error) {
	plan := replayPlan()
	if err := p3check.VerifyConsumers(ctx, b.js, plan); err != nil {
		if errors.Is(err, p3check.ErrConsumerDrift) {
			return nil, invalid("%v", err)
		}
		return nil, err
	}
	group := map[string]*durable{}
	for name, consumers := range plan {
		for consumer, spec := range consumers {
			if !needsSample(name, consumer, spec) {
				continue
			}
			d := group[consumer]
			if d == nil {
				d = &durable{name: consumer, filters: map[string][]string{}}
				group[consumer] = d
			}
			d.filters[name] = spec.Filters
		}
	}
	out := slices.Collect(maps.Values(group))
	slices.SortFunc(out, func(a, b *durable) int { return strings.Compare(a.name, b.name) })
	return out, nil
}

// 只对原场景支持的设备类别和一次性业务定时器注入重复消息，不能因消费者扩大过滤就放开其他路由。
func duplicateAllowed(subject string) bool {
	switch subject {
	case "timer.processor.debounce", "timer.command.expire", "timer.command.rrpc", "timer.command.retry",
		"timer.command.resend":
		return true
	}
	if matches(subject, "iot.up.*") {
		return true
	}
	return eventAllowed(subject, true)
}

func eventAllowed(subject string, all bool) bool {
	fields := strings.Split(subject, ".")
	if len(fields) != 6 || fields[0] != "iot" || fields[1] != "evt" {
		return false
	}
	switch fields[3] {
	case mq.EventTypeProp, mq.EventTypeStatus, mq.EventTypeEvent:
		return true
	case mq.EventTypeCmd, mq.EventTypeReply, mq.EventTypeDelivery, mq.EventTypeRaw:
		return all
	}
	return false
}

// 每种事件抽取 1%，保留低频的状态、计时器与指令类型参与重放的机会。
// 合成重复消息、经 data 重放过的消息都不能再次进入注入队列。
func sampler(pending chan<- duplicate, clk clock.Clock, until time.Time, dropped *atomic.Bool) nats.MsgHandler {
	seen := map[string]uint64{}
	return func(m *nats.Msg) {
		id := m.Header.Get(mq.HeaderMsgID)
		if id == "" || strings.HasSuffix(id, "-dup") ||
			m.Header.Get(mq.HeaderReplay) != "" || !duplicateAllowed(m.Subject) {
			return
		}
		at := clk.Now()
		if !at.Before(until) {
			return
		}
		key := m.Header.Get(mq.HeaderType)
		if strings.HasPrefix(m.Subject, "timer.") {
			key = m.Subject
		}
		seen[key]++
		if seen[key]%100 != 1 {
			return
		}
		header := maps.Clone(m.Header)
		header.Set(mq.HeaderMsgID, id+"-dup")
		dup := &nats.Msg{Subject: m.Subject, Header: header, Data: m.Data}
		select {
		case pending <- duplicate{at.Add(30 * time.Second), dup}:
		default:
			dropped.Store(true)
		}
	}
}

// 从真实 PubAck 取得重投记录的序号。不同消费者优先分配不同 mid，避免第一次重放被流去重。
func retain(msg *nats.Msg, ack *jetstream.PubAck, targets []*durable) {
	var best *durable
	for _, d := range targets {
		if !d.accepts(ack.Stream, msg.Subject) {
			continue
		}
		if d.last == nil {
			d.last = map[string]uint64{}
		}
		d.last[ack.Stream] = max(d.last[ack.Stream], ack.Sequence)
		// TD 写者须观察完整前缀，但只能用原三类事件发起补偿。
		if len(d.candidates) >= 100 || d.name == tdWriter && !eventAllowed(msg.Subject, false) {
			continue
		}
		if best == nil || len(d.candidates) < len(best.candidates) {
			best = d
		}
	}
	if best != nil {
		best.candidates = append(best.candidates, source{ack.Stream, ack.Sequence, msg})
	}
}

func (b bus) duplicate(ctx context.Context, clk clock.Clock, until time.Time,
	targets []*durable, r *record,
) (err error) {
	pending := make(chan duplicate, 8192)
	var dropped atomic.Bool
	var subs []*nats.Subscription
	defer func() { err = errors.Join(err, unsubscribe(subs)) }()
	for _, pattern := range []string{"iot.up.*", "iot.evt.>", "timer.>"} {
		s, err := b.conn.Subscribe(pattern, sampler(pending, clk, until, &dropped))
		if err != nil {
			return err
		}
		subs = append(subs, s)
	}
	if err := b.conn.FlushTimeout(5 * time.Second); err != nil {
		return err
	}
	var count int
	defer func() { r.observe("duplicates", float64(count)) }()
	done := clk.NewTimer(clk.Until(until.Add(31 * time.Second)))
	defer done.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-done.C():
			if dropped.Load() || len(pending) != 0 || count == 0 {
				return invalid("重复注入队列溢出、未在时限内发完或没有流量")
			}
			return nil
		case d := <-pending:
			if err := waitUntil(ctx, clk, d.at); err != nil {
				return err
			}
			ack, err := b.js.PublishMsg(ctx, d.msg)
			if err != nil {
				return err
			}
			if !ack.Duplicate {
				count++
				retain(d.msg, ack, targets)
			}
		}
	}
}

func (s source) deadLetter(name string, now time.Time) *nats.Msg {
	svc, _, _ := strings.Cut(name, "-")
	h := maps.Clone(s.msg.Header)
	seq := strconv.FormatUint(s.seq, 10)
	h.Set(mq.HeaderMsgID, "dlq-"+s.stream+"-"+seq+"-"+name)
	h.Set(mq.HeaderDLQStream, s.stream)
	h.Set(mq.HeaderDLQConsumer, name)
	h.Set(mq.HeaderDLQSubject, s.msg.Subject)
	h.Set(mq.HeaderDLQSequence, seq)
	h.Set(mq.HeaderDLQDelivered, "1")
	h.Set(mq.HeaderDLQReason, mq.DLQReasonPermanent+":LOAD_TEST")
	h.Set(mq.HeaderDLQTime, now.UTC().Format(mq.TimeLayout))
	return &nats.Msg{Subject: mq.DLQSubject(svc, name), Header: h, Data: s.msg.Data}
}

func (s source) verify(m *nats.Msg, name string) error {
	id := s.msg.Header.Get(mq.HeaderID)
	if m.Header.Get(mq.HeaderReplay) != "1" || m.Header.Get(mq.HeaderMsgID) != id+"-r1" ||
		m.Subject != s.msg.Subject || !bytes.Equal(m.Data, s.msg.Data) {
		return failed("%s 重放后消息标识、主题或正文不符", name)
	}
	if partition, ok := strings.CutPrefix(s.stream, mq.StreamUplink+"_"); ok {
		epoch, err := uuid.Parse(m.Header.Get("Iot-Source-Epoch"))
		if err != nil || epoch[6]>>4 != 7 || m.Header.Get("Iot-Source-Partition") != partition ||
			m.Header.Get("Iot-Source-Sequence") != strconv.FormatUint(s.seq, 10) {
			return failed("%s 重放丢失原始上行的代次、分区或序号", name)
		}
	}
	for _, key := range []string{mq.HeaderID, mq.HeaderSource, mq.HeaderTenant, mq.HeaderType, mq.HeaderTime} {
		if !slices.Equal(m.Header[key], s.msg.Header[key]) {
			return failed("%s 重放后 %s 不符", name, key)
		}
	}
	return nil
}

// HTTP 成功表示 data 已发布。另以独立的 core 订阅核实原 subject、消息身份和正文。
func (b bus) replayOne(ctx context.Context, clk clock.Clock, g *gateway, d *durable, s source) (err error) {
	id := s.msg.Header.Get(mq.HeaderID)
	observed := make(chan *nats.Msg, 1)
	sub, err := b.conn.Subscribe(s.msg.Subject, func(m *nats.Msg) {
		if m.Header.Get(mq.HeaderID) == id && m.Header.Get(mq.HeaderReplay) != "" {
			select {
			case observed <- m:
			default:
			}
		}
	})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, unsubscribe([]*nats.Subscription{sub})) }()
	// 同一连接的 DLQ PubAck 保证 SUB 已到达服务器。
	ack, err := b.js.PublishMsg(ctx, s.deadLetter(d.name, clk.Now()))
	if err != nil {
		return err
	}
	if ack.Stream != mq.StreamDLQ || ack.Duplicate {
		return invalid("合成死信未新写入 DLQ")
	}
	path := fmt.Sprintf("dlqMessages/%d:replay", ack.Sequence)
	out := new(datav1.ReplayDlqMessageResponse)
	if err := g.platform(ctx, http.MethodPost, path, &datav1.ReplayDlqMessageRequest{}, out); err != nil {
		return fmt.Errorf("通过 data 重放 %s: %w", d.name, err)
	}
	if out.GetReplayCount() != 1 || out.GetDuplicate() {
		return invalid("%s 未触发真实的死信重放", d.name)
	}
	timer := clk.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C():
		return invalid("%s 的重放消息没有返回原主题", d.name)
	case m := <-observed:
		return s.verify(m, d.name)
	}
}

func (b bus) replayFloor(ctx context.Context, d *durable, name string, seq uint64) (uint64, error) {
	stream, err := b.js.Stream(ctx, name)
	if err != nil {
		return 0, err
	}
	c, err := b.js.Consumer(ctx, name, d.name)
	if err != nil {
		return 0, err
	}
	target, err := writerTarget(ctx, stream, c)
	if err != nil {
		return 0, err
	}
	if target <= seq && slices.ContainsFunc(d.candidates, func(s source) bool { return s.stream == name }) {
		return 0, invalid("%s/%s 重放后的流序号没有推进", name, d.name)
	}
	return max(seq, target), nil
}

// 复制投递可直接使用 PubAck。死信 RPC 没有返回目标流序号，发布完成后按过滤器冻结实际水位。
// status 等主题有多个消费者，同一个副本必须在所有匹配的消费者上都得到确认。
func (b bus) replayTargets(ctx context.Context, ds []*durable, after bool) ([]floor, error) {
	var floors []floor
	for _, d := range ds {
		if len(d.candidates) == 0 || len(d.last) == 0 {
			return nil, invalid("%s 没有可重放的重复投递样本", d.name)
		}
		for name, seq := range d.last {
			if after {
				var err error
				seq, err = b.replayFloor(ctx, d, name, seq)
				if err != nil {
					return nil, err
				}
			}
			floors = append(floors, floor{name, d.name, seq})
		}
	}
	return floors, nil
}

func (b bus) awaitReplay(ctx context.Context, clk clock.Clock, ds []*durable, after bool, r *record) error {
	floors, err := b.replayTargets(ctx, ds, after)
	if err != nil {
		return err
	}
	stage := "duplicate"
	if after {
		stage = "replay"
	}
	for _, f := range floors {
		r.observe(stage+"."+f.stream+"."+f.durable+".stream_seq", float64(f.sequence))
	}
	deadline := clk.Now().Add(time.Minute)
	for {
		ok, err := b.caughtUp(ctx, floors)
		if err != nil {
			return err
		}
		if ok {
			return nil
		}
		if !clk.Now().Before(deadline) {
			return failed("%s 在一分钟内未得到所有匹配消费者的确认", stage)
		}
		if err := waitUntil(ctx, clk, clk.Now().Add(200*time.Millisecond)); err != nil {
			return err
		}
	}
}

func (b bus) redeliver(ctx context.Context, clk clock.Clock, g *gateway, p period, r *record) error {
	ds, err := b.consumers(ctx)
	if err != nil {
		return err
	}
	if err := b.duplicate(ctx, clk, time.UnixMilli(p.End).Add(-time.Minute), ds, r); err != nil {
		return err
	}
	if err := b.awaitReplay(ctx, clk, ds, false, r); err != nil {
		return err
	}
	for _, d := range ds {
		for _, s := range d.candidates {
			if err := b.replayOne(ctx, clk, g, d, s); err != nil {
				return err
			}
			if err := waitUntil(ctx, clk, clk.Now().Add(15*time.Millisecond)); err != nil {
				return err
			}
		}
		r.observe("dlq_replay."+d.name, float64(len(d.candidates)))
	}
	return b.awaitReplay(ctx, clk, ds, true, r)
}
