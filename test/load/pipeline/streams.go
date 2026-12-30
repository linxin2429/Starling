package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/test/internal/p3check"
)

const partitions = 8

type bus struct {
	conn *nats.Conn
	js   jetstream.JetStream
}

func openBus() (bus, error) {
	p, err := port("IOT_NATS_PORT", 4222)
	if err != nil {
		return bus{}, err
	}
	nc, err := nats.Connect("nats://127.0.0.1:"+p, nats.UserInfo("iotctl", os.Getenv("IOT_NATS_IOTCTL_PASSWORD")),
		nats.Name("load-pipeline"), nats.NoReconnect(), nats.Timeout(5*time.Second))
	if err != nil {
		return bus{}, err
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return bus{}, err
	}
	return bus{nc, js}, nil
}

func ready(stream *jetstream.StreamInfo) bool {
	c := stream.Cluster
	if stream.Config.Replicas != 3 || c == nil || c.Leader == "" || len(c.Replicas) != 2 {
		return false
	}
	for _, peer := range c.Replicas {
		if peer.Offline || !peer.Current {
			return false
		}
	}
	return true
}

func (b bus) preflight(ctx context.Context, name string) error {
	for _, stream := range mq.UplinkStreamNames(partitions) {
		s, err := b.js.Stream(ctx, stream)
		if err != nil {
			return err
		}
		if !ready(s.CachedInfo()) {
			return invalid("%s 的三个副本未全部就绪", stream)
		}
	}
	if name == redelivery {
		plan := p3check.Consumers(partitions, []string{"p0", "p1"}, []string{"default"})
		if err := p3check.VerifyConsumers(ctx, b.js, plan); err != nil {
			if errors.Is(err, p3check.ErrConsumerDrift) {
				return invalid("%v", err)
			}
			return err
		}
	}
	if name == scriptSlow || name == scriptMedium || name == scriptTenant || name == scriptAlloc || name == scriptDown {
		s, err := b.js.Stream(ctx, mq.StreamScriptRetry)
		if err != nil {
			return err
		}
		if s.CachedInfo().State.Msgs != 0 {
			return invalid("SCRIPT_RETRY 非空")
		}
	}
	return nil
}

func dlqFilter(name, fault string) string {
	switch name {
	case outage, columnSets, scriptDown, redelivery:
		return "dlq.>"
	case scriptAlloc, scriptSlow, scriptMedium, scriptTenant:
		return "dlq.processor.>"
	case debounce:
		if fault == "valkey" {
			return mq.DLQSubject("processor", "processor-timer")
		}
	case reconnect:
		return mq.DLQSubject("device", "device-status")
	}
	return ""
}

func (b bus) checkDLQ(ctx context.Context, filter string) error {
	if filter == "" {
		return nil
	}
	stream, err := b.js.Stream(ctx, mq.StreamDLQ)
	if err != nil {
		return err
	}
	info, err := stream.Info(ctx, jetstream.WithSubjectFilter(filter))
	if err != nil {
		return err
	}
	for subject, n := range info.State.Subjects {
		if n != 0 {
			return failed("%s 仍有 %d 条死信", subject, n)
		}
	}
	return nil
}

type backlog struct {
	MS         int64              `json:"time_ms"`
	Pending    [partitions]uint64 `json:"pending"`
	Paused     bool               `json:"paused"`
	RetryRatio float64            `json:"retry_ratio,omitempty"`
}

func (q backlog) total() uint64 {
	var sum uint64
	for _, v := range q.Pending {
		sum += v
	}
	return sum
}

func (b bus) sample(ctx context.Context, at time.Time, name string) (backlog, error) {
	q := backlog{MS: at.UnixMilli()}
	streams, durable := mq.UplinkStreamNames(partitions), "processor-uplink"
	if name == reconnect {
		streams, durable = mq.EventsStreamNames(partitions), "device-status"
	}
	for i, stream := range streams {
		c, err := b.js.Consumer(ctx, stream, durable)
		if err != nil {
			return q, err
		}
		info := c.CachedInfo()
		q.Pending[i] = info.NumPending
		if name == reconnect {
			q.Pending[i] += uint64(max(info.NumAckPending, 0))
		}
		q.Paused = q.Paused || info.Paused
	}
	if name == scriptSlow {
		s, err := b.js.Stream(ctx, mq.StreamScriptRetry)
		if err != nil {
			return q, err
		}
		info := s.CachedInfo()
		if info.Config.MaxBytes <= 0 {
			return q, invalid("SCRIPT_RETRY 未设置容量")
		}
		q.RetryRatio = float64(info.State.Bytes) / float64(info.Config.MaxBytes)
	}
	return q, nil
}

func (b bus) track(ctx context.Context, clk clock.Clock, name string, from, until time.Time) ([]backlog, error) {
	if err := waitUntil(ctx, clk, from); err != nil {
		return nil, err
	}
	interval := 5 * time.Second
	if name == reconnect {
		interval = time.Second
	}
	var rows []backlog
	for at := clk.Now(); at.Before(until); at = clk.Now() {
		row, err := b.sample(ctx, at, name)
		if err != nil {
			return rows, err
		}
		rows = append(rows, row)
		if err := waitUntil(ctx, clk, minTime(at.Add(interval), until)); err != nil {
			return rows, err
		}
	}
	return rows, nil
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

// sustained 按实际时间分四段。低水位逐段增加且末段中位数也高于首段，排除孤立的低值抖动。
func sustained(samples []backlog, p int) bool {
	var minima [4]uint64
	for i := range minima {
		minima[i] = math.MaxUint64
	}
	start := samples[0].MS
	span := samples[len(samples)-1].MS - start
	if span <= 0 {
		return false
	}
	span += max(1, span/int64(len(samples)-1))
	var first, last []uint64
	for _, q := range samples {
		j := 4 * (q.MS - start) / span
		v := q.total()
		if p >= 0 {
			v = q.Pending[p]
		}
		minima[j] = min(minima[j], v)
		switch j {
		case 0:
			first = append(first, v)
		case 3:
			last = append(last, v)
		}
	}
	if len(first) == 0 || len(last) == 0 || minima[0] >= minima[1] || minima[1] >= minima[2] || minima[2] >= minima[3] {
		return false
	}
	slices.Sort(first)
	slices.Sort(last)
	return first[len(first)/2] < last[len(last)/2]
}

func sampled(samples []backlog, p period, interval int64) error {
	if len(samples) < 4 || samples[0].MS-p.Start > interval || p.End-samples[len(samples)-1].MS > interval {
		return invalid("%s 队列样本未覆盖完整计量阶段", p.Name)
	}
	for i := 1; i < len(samples); i++ {
		if delta := samples[i].MS - samples[i-1].MS; delta <= 0 || delta > interval {
			return invalid("%s 队列采样不连续", p.Name)
		}
	}
	return nil
}

func subset(rows []backlog, p period) []backlog {
	from, _ := slices.BinarySearchFunc(rows, p.Start, compareTime)
	to, _ := slices.BinarySearchFunc(rows, p.End, compareTime)
	return rows[from:to]
}

func compareTime(row backlog, t int64) int {
	if row.MS < t {
		return -1
	}
	if row.MS > t {
		return 1
	}
	return 0
}

func checkGrowth(samples []backlog, durable string) error {
	if len(samples) < 4 {
		return invalid("%s 积压样本不足", durable)
	}
	for p := -1; p < partitions; p++ {
		// 另查后半段，避免故障初段积压为零掩盖后续持续上升。
		if sustained(samples, p) || len(samples) >= 8 && sustained(samples[len(samples)/2:], p) {
			part := "总计"
			if p >= 0 {
				part = "分区 " + strconv.Itoa(p)
			}
			return failed("%s %s 积压持续增长", durable, part)
		}
	}
	return nil
}

func (r *record) mustDrain(phase string) bool {
	return r.Scenario == scriptLoop ||
		r.Scenario == scriptAlloc && slices.Contains([]string{"native", "regex", "alloc"}, phase)
}

func (r *record) checkQueues(rows []backlog, p period) error {
	samples := subset(rows, p)
	if err := sampled(samples, p, 6000); err != nil {
		return err
	}
	var high uint64
	var retry float64
	var paused bool
	for _, row := range samples {
		high = max(high, row.total())
		retry = max(retry, row.RetryRatio)
		paused = paused || row.Paused
	}
	r.observe(p.Name+".uplink_pending_max", float64(high))
	if high > 10000 && slices.Contains([]string{baseline, singleBaseline, smallBaseline, density}, r.Scenario) {
		return failed("稳态 processor-uplink 最大积压 %d > 10000", high)
	}
	if r.Scenario == scriptSlow && p.Name == "large" {
		r.observe(p.Name+".script_retry_ratio_max", retry)
		if retry > 0.5 || paused {
			return failed("64 KiB 帧使 SCRIPT_RETRY 用量超过一半或 UPLINK 暂停")
		}
	}
	if high > 0 && r.mustDrain(p.Name) {
		end := p.End - (p.End-p.Start)/4
		if !slices.ContainsFunc(samples, func(q backlog) bool { return q.MS >= end && q.total() == 0 }) {
			return failed("%s 末段 UPLINK 未清空", p.Name)
		}
	}
	return checkGrowth(samples, "processor-uplink")
}

func (r *record) checkDrain(rows []backlog, start, lastUp int64) error {
	if lastUp < start {
		return invalid("没有最后重连时刻")
	}
	window := period{"重连尖峰", start + 10000, start + 60000, true}
	peak := subset(rows, window)
	if err := sampled(peak, window, 1500); err != nil {
		return err
	}
	if err := checkGrowth(peak, "device-status"); err != nil {
		return err
	}
	for _, row := range rows {
		if row.MS >= lastUp && row.total() == 0 {
			r.observe("device_status_drain_ms", float64(row.MS-lastUp))
			if row.MS-lastUp <= 60000 {
				return nil
			}
			break
		}
	}
	return failed("重连后 device-status 各分区未在 60 秒内全部清空")
}

func unsubscribe(subs []*nats.Subscription) error {
	var errs []error
	for _, s := range subs {
		dropped, err := s.Dropped()
		if dropped > 0 {
			errs = append(errs, invalid("%s 观测丢弃了 %d 条消息", s.Subject, dropped))
		}
		errs = append(errs, err, s.Unsubscribe())
	}
	return errors.Join(errs...)
}

func (b bus) arrivals(ctx context.Context, clk clock.Clock, start time.Time, r *record) (err error) {
	from, to := start.Add(10*time.Second), start.Add(time.Minute)
	var subs []*nats.Subscription
	defer func() { err = errors.Join(err, unsubscribe(subs)) }()
	var count [2]atomic.Uint64
	for i, subject := range []string{mq.EventTypeFilter(mq.EventTypeStatus), "timer.>"} {
		sub, err := b.conn.Subscribe(subject, func(*nats.Msg) {
			now := clk.Now()
			if !now.Before(from) && now.Before(to) {
				count[i].Add(1)
			}
		})
		if err != nil {
			return err
		}
		subs = append(subs, sub)
	}
	if err := b.conn.FlushTimeout(5 * time.Second); err != nil {
		return err
	}
	if !clk.Now().Before(from) {
		return invalid("错过重连尖峰采样窗口")
	}
	if err := waitUntil(ctx, clk, to); err != nil {
		return err
	}
	status, timers := float64(count[0].Load())/50, float64(count[1].Load())/50
	r.observe("device_status_rate", status)
	r.observe("timers_rate", timers)
	if status < 3000 || timers < 1500 {
		return invalid("重连负载不足，状态 %.1f/s，定时器 %.1f/s", status, timers)
	}
	return nil
}

// JetStream 对 NAK 和达到 MaxDeliver 都发出包含投递次数的通告。
func (b bus) deliveries(ctx context.Context, clk clock.Clock, pool string, end time.Time, r *record) (err error) {
	var high atomic.Uint64
	var malformed atomic.Bool
	var subs []*nats.Subscription
	defer func() { err = errors.Join(err, unsubscribe(subs)) }()
	for _, kind := range []string{"MSG_NAKED", "MAX_DELIVERIES"} {
		subject := strings.Join([]string{
			"$JS.EVENT.ADVISORY.CONSUMER", kind,
			mq.StreamScriptRetry, "processor-script-" + pool,
		}, ".")
		sub, err := b.conn.Subscribe(subject, func(msg *nats.Msg) {
			var data struct {
				Deliveries uint64 `json:"deliveries"`
			}
			if json.Unmarshal(msg.Data, &data) != nil || data.Deliveries == 0 {
				malformed.Store(true)
				return
			}
			for n := high.Load(); n < data.Deliveries; n = high.Load() {
				if high.CompareAndSwap(n, data.Deliveries) {
					break
				}
			}
		})
		if err != nil {
			return err
		}
		subs = append(subs, sub)
	}
	if err := b.conn.FlushTimeout(5 * time.Second); err != nil {
		return err
	}
	if err := waitUntil(ctx, clk, end); err != nil {
		return err
	}
	if malformed.Load() {
		return invalid("SCRIPT_RETRY 投递通告格式错误")
	}
	r.observe("script_retry_max_nak_deliveries", float64(high.Load()))
	// 末次 NAK 后还有一次成功处理，按 SIM-6 的判据取通告最大值加一。
	r.observe("script_retry_max_deliveries", float64(high.Load())+1)
	if high.Load() >= 19 {
		return failed("SCRIPT_RETRY 的最大投递次数达到 20")
	}
	return nil
}

// 每次轮次只观察目标池的 durable。没有 NAK 不能单独证明存在转存消息。
func (b bus) retryWindow(ctx context.Context, clk clock.Clock, pool string, end time.Time, r *record) error {
	c, err := b.js.Consumer(ctx, mq.StreamScriptRetry, "processor-script-"+pool)
	if err != nil {
		return err
	}
	before := c.CachedInfo()
	if before.Config.MaxDeliver != 20 {
		return invalid("SCRIPT_RETRY 目标消费者投递上限不符")
	}
	if err := b.deliveries(ctx, clk, pool, end, r); err != nil {
		return err
	}
	after, err := c.Info(ctx)
	if err != nil {
		return err
	}
	if !before.Created.Equal(after.Created) || after.Delivered.Consumer <= before.Delivered.Consumer {
		return invalid("SCRIPT_RETRY 目标消费者被重建或未观察到实际投递")
	}
	r.observe("script_retry_delivered", float64(after.Delivered.Consumer-before.Delivered.Consumer))
	return nil
}

func (b bus) checkRetry(ctx context.Context, pool string) error {
	c, err := b.js.Consumer(ctx, mq.StreamScriptRetry, "processor-script-"+pool)
	if err != nil {
		return err
	}
	info := c.CachedInfo()
	if info.NumPending != 0 || info.NumAckPending != 0 {
		return failed("SCRIPT_RETRY 目标池仍有 %d 条待处理、%d 条待确认", info.NumPending, info.NumAckPending)
	}
	stream, err := b.js.Stream(ctx, mq.StreamScriptRetry)
	if err != nil {
		return err
	}
	if pending := stream.CachedInfo().State.Msgs; pending != 0 {
		return failed("SCRIPT_RETRY 未排空，仍有 %d 条消息", pending)
	}
	return nil
}

func (r *record) queues(rows []backlog, p period) error {
	switch {
	case r.Scenario == scriptDown && p.Name == "fault":
		p.Start = r.Events["pool_stopped"]
		p.End = p.Start + int64(10*time.Minute/time.Millisecond)
	case r.Scenario == scriptAlloc && p.Name == "fault":
		phases := allocPhases(p)
		errs := make([]error, 0, len(phases))
		for _, part := range phases {
			errs = append(errs, r.checkQueues(rows, part))
		}
		return errors.Join(errs...)
	}
	return r.checkQueues(rows, p)
}
