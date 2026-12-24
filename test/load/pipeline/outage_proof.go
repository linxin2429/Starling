package pipeline

import (
	"context"
	"path/filepath"
	"time"
)

type retryCount struct {
	NAK     int
	ACK     int
	Evicted int
}

// 只承认本次运行、完整覆盖停机与恢复的证据。动态重投计数器没有出现不能单独证明零重投。
func (j *job) writerRetries(ctx context.Context, p period) error {
	var proof writerEvidence
	if err := readJSON(filepath.Join(j.l.runDir, "writer-outage.json"), &proof); err != nil {
		return invalid("缺少 JetStream 写入观测: %v", err)
	}
	if proof.ID == "" || proof.ID != j.l.runID {
		return invalid("写入观测与运行编号不符")
	}
	freeze := j.r.Events["adapter_freeze"]
	if freeze <= 0 || freeze > p.Start {
		return invalid("缺少写入适配器注入时间")
	}
	p.Start = freeze
	resume := time.UnixMilli(j.r.Events["adapter_resume"])
	counts, err := proof.check(p, resume)
	if err != nil {
		return err
	}
	var total retryCount
	for name, n := range counts {
		j.r.observe("outage."+name+".nak", float64(n.NAK))
		j.r.observe("outage."+name+".redelivered", float64(n.ACK))
		total.NAK += n.NAK
		total.ACK += n.ACK
		total.Evicted += n.Evicted
	}
	j.r.observe("outage.nak", float64(total.NAK))
	j.r.observe("outage.redelivered", float64(total.ACK))
	j.r.observe("outage.trace_evicted", float64(total.Evicted))
	return j.writerMetrics(ctx, p, resume, counts)
}

func (p writerEvidence) check(window period, resume time.Time) (map[string]retryCount, error) {
	freeze, end := time.UnixMilli(window.Start), time.UnixMilli(window.End)
	if len(p.Opened) != 2 || p.Opened[0].Before(freeze) || p.Opened[1].Before(freeze) {
		return nil, invalid("写入副本开路时间缺失或早于注入")
	}
	if err := p.observed(freeze, end); err != nil {
		return nil, err
	}
	opened := p.Opened[0]
	if p.Opened[1].After(opened) {
		opened = p.Opened[1]
	}
	if opened.Sub(freeze) > time.Minute {
		return nil, invalid("注入首分钟内未观测到双副本开路")
	}
	counts := map[string]retryCount{}
	for name, streams := range writerSubjects() {
		counts[name] = retryCount{}
		for _, s := range streams {
			if err := p.checkConsumer(s+"/"+name, freeze, opened, resume, end); err != nil {
				return nil, err
			}
			if _, ok := p.Oldest[s]; name == traceWriter && !ok {
				return nil, invalid("缺少 %s 恢复前的流首序号", s)
			}
		}
	}
	if err := p.pair(freeze, resume, end, counts); err != nil {
		return nil, err
	}
	return counts, nil
}

// 计数器从未出现时也要求所有 NATS 观测订阅完整覆盖故障和恢复窗口。
func (p writerEvidence) observed(freeze, end time.Time) error {
	if p.Since.IsZero() || p.Since.After(freeze.Add(time.Millisecond)) || p.Until.Before(end) ||
		p.Subjects != writerSubscriptionCount() {
		return invalid("未完整覆盖写端停机与恢复的 NATS 观测订阅")
	}
	return nil
}

func writerSubscriptionCount() int {
	count := 0
	for _, limit := range writerLimits() {
		count += 3 + limit - 1 // NAK、Term、超过最大投递次数，以及第二次到最后一次投递的 ACK。
	}
	return count
}

// pkg/mq 允许暂停前已发出的 pull 完成，单次最长 5s。1s 轮询另留 1s 网络调度误差。
// 没有在途拉取之后不能再收到任何新消息，累计消费者序号也不能因为先重投后 ACK 而“恢复原值”。
func (p writerEvidence) checkConsumer(key string, freeze, opened, resume, end time.Time) error {
	before, open, paused, frozen, final := p.Initial[key], p.Opening[key], p.Paused[key], p.Frozen[key], p.Final[key]
	if before.Created.IsZero() || before.At.After(freeze) || freeze.Sub(before.At) > 30*time.Second {
		return invalid("%s 缺少注入前的消费者快照", key)
	}
	for _, s := range []writerState{before, open, paused, frozen, final} {
		if !s.Created.Equal(before.Created) {
			return invalid("%s 观测缺失或 durable 重建", key)
		}
		if s.Redelivered != 0 {
			return failed("%s 出现未确认的重投", key)
		}
	}
	if before.Delivered > open.Delivered || open.Delivered > paused.Delivered || frozen.Delivered > final.Delivered {
		return invalid("%s 消费者序号倒退", key)
	}
	if paused.Waiting != 0 || frozen.Waiting != 0 || frozen.Delivered != paused.Delivered {
		return failed("%s 暂停期间仍有拉取或发生投递 (%d → %d)", key, paused.Delivered, frozen.Delivered)
	}
	return p.checkTime(key, opened, resume, end)
}

func (p writerEvidence) checkTime(key string, opened, resume, end time.Time) error {
	open, paused, frozen, final := p.Opening[key], p.Paused[key], p.Frozen[key], p.Final[key]
	if open.At.Before(opened) || open.At.Sub(opened) > 2*time.Second ||
		paused.At.Before(open.At) || paused.At.Sub(opened) > 7*time.Second {
		return invalid("%s 错过开路或在途拉取结束时的投递快照", key)
	}
	if frozen.At.After(resume.Add(time.Millisecond)) || resume.Sub(frozen.At) > 2*time.Second ||
		final.At.Before(end) || final.At.Sub(end) > 2*time.Second {
		return invalid("%s 恢复发起或补写截止时缺少快照", key)
	}
	return nil
}

// 开路前已投递的批次可能在另一分区触发开路时正逐条结算。用原始交付序号判定其来源。
func (p writerEvidence) initialNAK(freeze time.Time, counts map[string]retryCount) (map[floor]writerDelivery, error) {
	pending := make(map[floor]writerDelivery)
	if len(p.NAK) > maxWriterNAK {
		return nil, failed("开路前 NAK 超过双副本批容量")
	}
	for _, v := range p.NAK {
		key := v.Stream + "/" + v.Consumer
		id := floor{v.Stream, v.Consumer, v.Sequence}
		if _, ok := pending[id]; ok || v.Attempts != 1 || v.Sequence == 0 || v.Delivered == 0 ||
			v.Delivered > p.Opening[key].Delivered || v.Time.Before(freeze) || v.Time.After(p.Paused[key].At) {
			return nil, failed("%s 流序号 %d 不是开路前批次的一次首投 NAK", key, v.Sequence)
		}
		pending[id] = v
		n := counts[v.Consumer]
		n.NAK++
		counts[v.Consumer] = n
	}
	return pending, nil
}

// 恢复后的补投必须既有同一流、同一 durable、同一消息的第二次正 ACK，也有服务端 ACK 水位。
func (p writerEvidence) pair(freeze, resume, end time.Time, counts map[string]retryCount) error {
	pending, err := p.initialNAK(freeze, counts)
	if err != nil {
		return err
	}
	for _, v := range p.ACK {
		key := v.Stream + "/" + v.Consumer
		id := floor{v.Stream, v.Consumer, v.Sequence}
		if _, ok := pending[id]; !ok || v.Attempts != 2 || v.Time.Before(resume) || v.Time.After(end) ||
			v.Delivered <= p.Frozen[key].Delivered || v.Delivered > p.Final[key].Delivered ||
			v.Sequence > p.Final[key].AckFloor {
			return failed("%s 流序号 %d 不是恢复后已确认的唯一补投", key, v.Sequence)
		}
		delete(pending, id)
		n := counts[v.Consumer]
		n.ACK++
		counts[v.Consumer] = n
	}
	return p.evictedNAK(freeze, resume, pending, counts)
}

// TRACE 按容量丢弃最旧消息，非设备库完整补写范围。缺少通告或恢复前尚未越过流首序号均不豁免。
func (p writerEvidence) evictedNAK(
	freeze, resume time.Time, pending map[floor]writerDelivery, counts map[string]retryCount,
) error {
	for _, v := range p.Evictions {
		key := v.Stream + "/" + v.Consumer
		if v.Consumer != traceWriter || v.Attempts != 1 || v.Reason != traceUnacked && v.Reason != traceLimits ||
			v.Sequence == 0 || v.Sequence >= p.Oldest[v.Stream] ||
			v.Delivered == 0 || v.Delivered > p.Frozen[key].Delivered ||
			v.Time.Before(freeze) || v.Time.After(resume) {
			return failed("TRACE 终止通告缺少首投与流首序号证据")
		}
		id := floor{v.Stream, v.Consumer, v.Sequence}
		if orig, ok := pending[id]; ok && orig.Delivered == v.Delivered {
			delete(pending, id)
			n := counts[traceWriter]
			n.Evicted++
			counts[traceWriter] = n
		}
	}
	for id := range pending {
		return failed("%s/%s 流序号 %d 缺少补投确认", id.stream, id.durable, id.sequence)
	}
	return nil
}
