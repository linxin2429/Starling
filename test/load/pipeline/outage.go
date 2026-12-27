package pipeline

import (
	"context"
	"errors"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/linxin2429/Starling/pkg/mq"
)

// outageMetrics 在恢复后回读停机窗口，避免结束时一次补处理掩盖最新值或指令也停了整段的情况。
func (j *job) outageMetrics(ctx context.Context) error {
	start, resume := j.r.Events["adapter_stop"], j.r.Events["adapter_resume"]
	if start <= 0 || resume-start < 30*time.Minute.Milliseconds() {
		return invalid("taosAdapter 停机未达到 30 分钟")
	}
	ready := j.r.Events["adapter_ready"]
	if ready < resume {
		return invalid("缺少 taosAdapter 恢复就绪时间")
	}
	if ready-resume > 15*time.Minute.Milliseconds() {
		return failed("taosAdapter 恢复就绪耗时超过 15 分钟")
	}
	cut := period{"outage", start, resume, true}
	recovery := cut
	recovery.End += 15 * time.Minute.Milliseconds()
	if err := j.outageServices(ctx, cut, recovery); err != nil {
		return err
	}
	return j.writerRetries(ctx, recovery)
}

func (j *job) outageServices(ctx context.Context, cut, recovery period) error {
	// Prometheus 默认回看可达数分钟。每次只取两个抓取周期，两个副本同时消失时显式补零。
	up, err := j.monitor.phase(ctx, recovery,
		`min_over_time((sum(last_over_time(up{service="data-writer"}[30s])) or vector(0))[$window:15s])`)
	if err != nil {
		return err
	}
	if up != 2 {
		return invalid("停机及恢复期间未持续观测到两个 data-writer 副本")
	}
	paused, err := j.monitor.phase(ctx, cut,
		`count(max_over_time(iot_data_tdengine_circuit_state{service="data-writer"}[$window]) == 2) or vector(0)`)
	if err != nil {
		return err
	}
	if paused != 2 {
		return invalid("taosAdapter 停机未触发全部写入副本的熔断")
	}
	const terminal = `iot_mq_messages_handled_total{result=~"term|dlq",` +
		`consumer=~"processor-uplink|processor-script-.*|data-writer-(tdengine|cmdlog)"}`
	if err := j.counterStable(ctx, recovery, terminal, "terminated", "上行或写入消息终止或转入死信"); err != nil {
		return err
	}
	latest := `iot_data_writer_end_to_end_seconds_count{consumer="data-writer-latest"}`
	if err := j.continuous(ctx, cut, "latest", latest); err != nil {
		return err
	}
	if j.l.Name == columnSets {
		return nil
	}
	if err := j.continuous(ctx, cut, "commands", `iot_command_results_total{result="succeeded"}`); err != nil {
		return err
	}
	v, err := j.monitor.increase(ctx, cut, `iot_mq_messages_handled_total{consumer="device-status",result="ack"}`)
	if err != nil {
		return err
	}
	j.r.observe("outage.device_status", v)
	if v <= 0 {
		return failed("taosAdapter 停机期间未观测到状态事件处理成功")
	}
	return nil
}

func (j *job) continuous(ctx context.Context, p period, name, series string) error {
	const window = "min_over_time((sum(rate("
	v, err := j.monitor.phase(ctx, p, window+series+"[1m])) or vector(0))[$window:30s])")
	if err != nil {
		return err
	}
	j.r.observe("outage."+name+"_min_rate", v)
	if v <= 0 {
		return failed("taosAdapter 停机期间 %s 出现连续 1 分钟没有处理成功的窗口", name)
	}
	return nil
}

func (j *job) counterStable(ctx context.Context, p period, series, name, label string) error {
	resets, err := j.monitor.phase(ctx, p, "sum(resets("+series+"[$window])) or vector(0)")
	if err != nil {
		return err
	}
	if resets != 0 {
		return invalid("%s计数器在窗口内发生复位", label)
	}
	expr := "sum(" + series + ") or vector(0)"
	start, err := j.monitor.query(ctx, expr, time.UnixMilli(p.Start))
	if err != nil {
		return err
	}
	end, err := j.monitor.query(ctx, expr, time.UnixMilli(p.End))
	if err != nil {
		return err
	}
	j.r.observe("outage."+name, end-start)
	if end < start {
		return invalid("%s计数器发生复位", label)
	}
	if end > start {
		return failed("停机及恢复期间%s %.0f 次", label, end-start)
	}
	return nil
}

// floor 使用 JetStream 流序号。同一消息的重投会改变消费者序号，不应推进补写水位。
type floor struct {
	stream, durable string
	sequence        uint64
}

func (b bus) uplinkFloors(ctx context.Context) ([]floor, error) {
	var out []floor
	for _, name := range mq.UplinkStreamNames(partitions) {
		stream, err := b.js.Stream(ctx, name)
		if err != nil {
			return nil, err
		}
		out = append(out, floor{name, "processor-uplink", stream.CachedInfo().State.LastSeq})
	}
	return out, nil
}

// 同一个 EVENTS 分区还含有该消费者不处理的事件。对每个过滤器冻结最后一条匹配消息的流序号。
// 兴趣保留可能已经移除已确认的消息，以已有的实际投递序号作为下界。
func writerTarget(ctx context.Context, stream jetstream.Stream, consumer jetstream.Consumer) (uint64, error) {
	info := consumer.CachedInfo()
	filters := info.Config.FilterSubjects
	if info.Config.FilterSubject != "" {
		filters = []string{info.Config.FilterSubject}
	}
	if len(filters) == 0 {
		return stream.CachedInfo().State.LastSeq, nil
	}
	seq := info.Delivered.Stream
	for _, filter := range filters {
		msg, err := stream.GetLastMsgForSubject(ctx, filter)
		if errors.Is(err, jetstream.ErrMsgNotFound) {
			continue
		}
		if err != nil {
			return 0, err
		}
		seq = max(seq, msg.Sequence)
	}
	if info.NumPending > 0 && seq <= info.Delivered.Stream {
		// 取水位期间，最后一条待读消息也可能已被确认并删除。
		after, err := consumer.Info(ctx)
		if err != nil {
			return 0, err
		}
		if after.Delivered.Stream <= seq {
			return 0, invalid("%s/%s 有待读消息却找不到匹配的流序号", info.Stream, info.Name)
		}
		seq = after.Delivered.Stream
	}
	return seq, nil
}

func (b bus) writerFloors(ctx context.Context, name string) ([]floor, error) {
	var out []floor
	for _, streamName := range mq.EventsStreamNames(partitions) {
		stream, err := b.js.Stream(ctx, streamName)
		if err != nil {
			return nil, err
		}
		for _, d := range []string{"data-writer-tdengine", "data-writer-cmdlog"} {
			if d == "data-writer-cmdlog" && name == columnSets {
				continue
			}
			consumer, err := b.js.Consumer(ctx, streamName, d)
			if err != nil {
				return nil, err
			}
			seq, err := writerTarget(ctx, stream, consumer)
			if err != nil {
				return nil, err
			}
			out = append(out, floor{streamName, d, seq})
		}
	}
	return out, nil
}

// 过滤消费者跳过不匹配的消息时只推进投递位置，确认水位要到下一条匹配的消息得到确认才更新。
// 没有未确认的消息时，投递位置之前匹配的消息都已确认，不能再要求水位达到目标。
func reached(q *jetstream.ConsumerInfo, seq uint64) bool {
	if q.NumAckPending == 0 {
		return q.Delivered.Stream >= seq
	}
	return q.AckFloor.Stream >= seq && q.Delivered.Stream > seq
}

func (b bus) caughtUp(ctx context.Context, targets []floor) (bool, error) {
	for _, f := range targets {
		if f.stream == mq.StreamScriptRetry {
			s, err := b.js.Stream(ctx, f.stream)
			if err != nil {
				return false, err
			}
			state := s.CachedInfo().State
			if state.Msgs != 0 && state.FirstSeq <= f.sequence {
				return false, nil
			}
			continue
		}
		c, err := b.js.Consumer(ctx, f.stream, f.durable)
		if err != nil {
			return false, err
		}
		if !reached(c.CachedInfo(), f.sequence) {
			return false, nil
		}
	}
	return true, nil
}

func (e *experiment) awaitFloors(ctx context.Context, stage string, resume time.Time, targets []floor) error {
	for _, f := range targets {
		e.r.observe("outage."+f.stream+"."+f.durable+".stream_seq", float64(f.sequence))
	}
	deadline := resume.Add(15 * time.Minute)
	for !e.clk.Now().After(deadline) {
		ok, err := e.bus.caughtUp(ctx, targets)
		if err != nil {
			return err
		}
		if ok && !e.clk.Now().After(deadline) {
			e.r.observe(stage, e.clk.Since(resume).Seconds())
			return nil
		}
		if !e.clk.Now().Before(deadline) {
			break
		}
		if err := waitUntil(ctx, e.clk, minTime(deadline, e.clk.Now().Add(time.Second))); err != nil {
			return err
		}
	}
	return failed("TDengine 恢复 15 分钟后，%s 仍有未确认的消息", stage)
}

func (e *experiment) catchUp(ctx context.Context) error {
	e.r.event("adapter_ready", e.clk.Now())
	resume := time.UnixMilli(e.r.Events["adapter_resume"])
	// 先等停机前后已接入的上行完成事件投递，再固定下游各写入消费者的确认目标。
	up, err := e.bus.uplinkFloors(ctx)
	if err != nil {
		return err
	}
	if err := e.awaitFloors(ctx, "uplink_catch_up_seconds", resume, up); err != nil {
		return err
	}
	// 已确认的 UPLINK 可能先转存至 SCRIPT_RETRY。WorkQueue 中这批消息全部移除后，才能冻结写入水位。
	retry, err := e.bus.js.Stream(ctx, mq.StreamScriptRetry)
	if err != nil {
		return err
	}
	pending := []floor{{mq.StreamScriptRetry, "workqueue", retry.CachedInfo().State.LastSeq}}
	if err := e.awaitFloors(ctx, "script_catch_up_seconds", resume, pending); err != nil {
		return err
	}
	targets, err := e.bus.writerFloors(ctx, e.l.Name)
	if err != nil {
		return err
	}
	return e.awaitFloors(ctx, "catch_up_seconds", resume, targets)
}

// 最终逐条验数独立记录耗时。补写时限只取恢复发起到写入水位全部越过，不能用后续核对重试延长。
func (e *experiment) verifyResults(ctx context.Context) error {
	start := e.clk.Now()
	err := e.sim.verify(ctx, e.degraded)
	e.r.observe("verification_seconds", e.clk.Since(start).Seconds())
	return err
}
