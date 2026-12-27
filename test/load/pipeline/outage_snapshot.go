package pipeline

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/linxin2429/Starling/pkg/mq"
)

// 累计消费者序号在新投递、重投时均会增加。续期与 Hold 在本地的消息不会推进这个序号。
type writerState struct {
	Created     time.Time `json:"created"`
	At          time.Time `json:"at"`
	Delivered   uint64    `json:"delivered"`
	AckFloor    uint64    `json:"ack_floor_stream"`
	Waiting     int       `json:"waiting"`
	Pending     int       `json:"ack_pending"`
	Redelivered int       `json:"redelivered_pending"`
}

type writerSnapshot map[string]writerState

type writerEvidence struct {
	ID      string         `json:"run_id"`
	Opened  []time.Time    `json:"opened"`
	Initial writerSnapshot `json:"initial"`
	// Opening 是全部副本打开后的首个快照，Paused 还要求已发出的拉取完成。
	Opening writerSnapshot    `json:"opening"`
	Paused  writerSnapshot    `json:"paused"`
	Frozen  writerSnapshot    `json:"before_resume"`
	Final   writerSnapshot    `json:"after_recovery"`
	Oldest  map[string]uint64 `json:"trace_first_seq"`
	writerEvents
}

func writerSubjects() map[string][]string {
	return map[string][]string{
		tdWriter: mq.EventsStreamNames(partitions), cmdWriter: mq.EventsStreamNames(partitions),
		traceWriter: mq.TraceStreamNames(partitions), tslWriter: {mq.StreamDomain},
	}
}

func (j *job) writerSnapshot(ctx context.Context) (writerSnapshot, error) {
	state := make(writerSnapshot)
	limits := writerLimits()
	for name, streams := range writerSubjects() {
		for _, stream := range streams {
			at := j.clk.Now()
			c, err := j.bus.js.Consumer(ctx, stream, name)
			if err != nil {
				return nil, err
			}
			v := c.CachedInfo()
			if v.Config.AckPolicy != jetstream.AckExplicitPolicy || v.Config.MaxDeliver != limits[name] ||
				v.Created.IsZero() {
				return nil, invalid("%s/%s 的确认策略、投递上限或创建时间不符合要求", stream, name)
			}
			state[stream+"/"+name] = writerState{
				Created: v.Created, At: at, Delivered: v.Delivered.Consumer,
				AckFloor: v.AckFloor.Stream, Waiting: v.NumWaiting, Pending: v.NumAckPending,
				Redelivered: v.NumRedelivered,
			}
		}
	}
	return state, nil
}

// Writer 只读查询，不能把服务加入容器故障注入的可变白名单。
func (c containers) writerOpenings(ctx context.Context, from, until time.Time) ([]time.Time, error) {
	if !c.enabled() {
		return nil, invalid("禁止读取日常环境的 data-writer")
	}
	raw, err := c.run(ctx, "ps", "--quiet", "--no-trunc", "--filter", "label=com.docker.compose.project="+c.l.project,
		"--filter", "label=com.docker.compose.service=data-writer")
	if err != nil {
		return nil, err
	}
	ids := strings.Fields(string(raw))
	if len(ids) != 2 || ids[0] == ids[1] {
		return nil, invalid("未找到两个独立 data-writer 容器")
	}
	var opened []time.Time
	valid := regexp.MustCompile("^[0-9a-f]{64}$")
	for _, id := range ids {
		if !valid.MatchString(id) {
			return nil, invalid("data-writer 容器 ID 格式无效")
		}
		data, err := c.run(ctx, "logs", "--since", from.UTC().Format(time.RFC3339Nano),
			"--until", until.UTC().Format(time.RFC3339Nano), id)
		if err != nil {
			return nil, err
		}
		t, err := openingTime(data, from, until)
		if err != nil {
			return nil, err
		}
		opened = append(opened, t)
	}
	return opened, nil
}

func openingTime(lines []byte, from, until time.Time) (time.Time, error) {
	var result time.Time
	for line := range bytes.SplitSeq(lines, []byte{'\n'}) {
		if !bytes.Contains(line, []byte("写入依赖熔断状态变化")) {
			continue
		}
		var entry struct {
			Dependency string    `json:"dependency"`
			Msg        string    `json:"msg"`
			Time       time.Time `json:"time"`
			State      int       `json:"state"`
		}
		if json.Unmarshal(line, &entry) != nil {
			return result, invalid("无法识别 writer 熔断状态变化")
		}
		if entry.Dependency != "tdengine" || entry.Msg != "写入依赖熔断状态变化" ||
			entry.Time.Before(from) || entry.Time.After(until) {
			continue
		}
		if !result.IsZero() || entry.State != 2 {
			return result, failed("停机期间 data-writer TDengine 熔断未保持打开")
		}
		result = entry.Time
	}
	if result.IsZero() {
		return result, invalid("未观测到 data-writer TDengine 开路时间")
	}
	return result, nil
}

func (p *writerEvidence) capturePause(samples []writerSnapshot) error {
	if len(p.Opened) != 2 || p.Opened[0].IsZero() || p.Opened[1].IsZero() {
		return invalid("缺少双副本开路时间")
	}
	opened := p.Opened[0]
	if p.Opened[1].After(opened) {
		opened = p.Opened[1]
	}
	p.Opening, p.Paused = writerSnapshot{}, writerSnapshot{}
	for _, states := range samples {
		for k, v := range states {
			if v.At.Before(opened) {
				continue
			}
			if err := p.observeConsumer(k, v); err != nil {
				p.Frozen = states
				return err
			}
		}
	}
	if len(p.Paused) != partitions*3+1 || len(p.Paused) != len(p.Initial) {
		return invalid("未采齐暂停后的消费者快照")
	}
	return nil
}

func (p *writerEvidence) observeConsumer(k string, v writerState) error {
	if _, ok := p.Opening[k]; !ok {
		p.Opening[k] = v
	}
	if first, ok := p.Paused[k]; ok {
		if v.Delivered != first.Delivered || v.Waiting != 0 {
			return failed("%s 暂停后仍有投递或拉取", k)
		}
	} else if v.Waiting == 0 {
		p.Paused[k] = v
	}
	return nil
}

// 按秒记录开路边界，保留每个 durable 的首个无在途拉取快照。在手动恢复之前再次取数。
// 期间无需高频查询，消费者序号只增不减，Created 变化按重建处理。
func (e *experiment) observePause(ctx context.Context, until time.Time, p *writerEvidence) error {
	from := time.UnixMilli(e.r.Events["adapter_freeze"])
	end := from.Add(time.Minute)
	var samples []writerSnapshot
	for at := e.clk.Now(); at.Before(end); at = e.clk.Now() {
		snapshot, err := e.writerSnapshot(ctx)
		if err != nil {
			return err
		}
		samples = append(samples, snapshot)
		if err := waitUntil(ctx, e.clk, at.Add(time.Second)); err != nil {
			return err
		}
	}
	opened, err := e.containers.writerOpenings(ctx, from, end)
	if err != nil {
		return err
	}
	p.Opened = opened
	if err := p.capturePause(samples); err != nil {
		return err
	}
	if err := waitUntil(ctx, e.clk, until); err != nil {
		return err
	}
	p.Oldest = make(map[string]uint64)
	for _, name := range mq.TraceStreamNames(partitions) {
		stream, err := e.bus.js.Stream(ctx, name)
		if err != nil {
			return err
		}
		s := stream.CachedInfo()
		if s.Config.Discard != jetstream.DiscardOld || s.Config.MaxBytes <= 0 ||
			s.Config.Retention != jetstream.WorkQueuePolicy || s.Config.MaxAge < 45*time.Minute {
			return invalid("%s 未按照 TRACE 容量与淘汰策略配置", name)
		}
		p.Oldest[name] = s.State.FirstSeq
	}
	p.Frozen, err = e.writerSnapshot(ctx)
	return err
}

func (e *experiment) tdOutage(ctx context.Context) (err error) {
	phase := "steady"
	if e.l.Name == columnSets {
		phase = "outage"
	}
	start, err := e.t.at(phase)
	if err != nil {
		return err
	}
	if err := waitUntil(ctx, e.clk, start.Add(-5*time.Second)); err != nil {
		return err
	}
	w, err := e.bus.watchWriters(e.clk)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, unsubscribe(w.subs)) }()
	p := writerEvidence{ID: e.l.runID}
	defer func() { err = errors.Join(err, writeJSON(filepath.Join(e.l.runDir, "writer-outage.json"), p)) }()
	p.Initial, err = e.writerSnapshot(ctx)
	if err != nil {
		return err
	}
	if err := e.wait(ctx, phase); err != nil {
		return err
	}
	err = e.containers.outage(ctx, e.r, func(ctx context.Context, until time.Time) error {
		return e.observePause(ctx, until, &p)
	})
	if err != nil {
		return err
	}
	if err := e.catchUp(ctx); err != nil {
		return err
	}
	// 补写完成后继续观察至整个恢复窗口结束，不能漏掉后续重投或再次打开。
	deadline := time.UnixMilli(e.r.Events["adapter_resume"]).Add(15 * time.Minute)
	if err := waitUntil(ctx, e.clk, deadline); err != nil {
		return err
	}
	p.Final, err = e.writerSnapshot(ctx)
	if err != nil {
		return err
	}
	p.writerEvents, err = w.collect(ctx, e.bus.conn)
	return err
}
