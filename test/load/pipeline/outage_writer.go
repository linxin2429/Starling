package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go"

	"github.com/linxin2429/Starling/pkg/clock"
)

const (
	tdWriter    = "data-writer-tdengine"
	cmdWriter   = "data-writer-cmdlog"
	traceWriter = "data-writer-trace"
	tslWriter   = "data-dom-tsl"
	advisory    = "$JS.EVENT.ADVISORY.CONSUMER."
	// 两个进程各最多两批写失败（每批 1000 条）和两批预读失败（每批 500 条）。
	// 这是证据容量上限，不能用它替代逐条 NAK、投递序号、ACK 与计数器核对。
	maxWriterNAK = 2 * (2*1000 + 2*500)
)

// writerLimits 是各写者的处理次数上限，由客户端判断，服务端不限投递次数。
func writerLimits() map[string]int {
	return map[string]int{tdWriter: 8, cmdWriter: 8, traceWriter: 5, tslWriter: 12}
}

// 一条记录仅包含 JetStream 元数据。流序号标识原消息，消费者序号标明第几次实际交付。
type writerDelivery struct {
	Stream    string    `json:"stream"`
	Consumer  string    `json:"consumer"`
	Sequence  uint64    `json:"stream_seq"`
	Delivered uint64    `json:"consumer_seq"`
	Attempts  uint64    `json:"deliveries"`
	Time      time.Time `json:"timestamp"`
}

type traceEviction struct {
	writerDelivery
	Reason string `json:"reason"`
}

type writerEvents struct {
	Since     time.Time        `json:"watch_since"`
	Until     time.Time        `json:"watch_until"`
	Subjects  int              `json:"watch_subjects"`
	NAK       []writerDelivery `json:"nak"`
	ACK       []writerDelivery `json:"ack"`
	Evictions []traceEviction  `json:"trace_evictions"`
}

type writerMonitor struct {
	mu     sync.Mutex
	clk    clock.Clock
	subs   []*nats.Subscription
	events writerEvents
	err    error
}

// 只读观察四种 durable 的服务端通告和第 2 次起的 ACK。避免把正常流量的逐条 ACK
// （以及第 1 次投递的续期）复制到压测进程。负载项目同一账户、无 JetStream domain。
func (b bus) watchWriters(clk clock.Clock) (*writerMonitor, error) {
	w := &writerMonitor{clk: clk}
	for durable, limit := range writerLimits() {
		subjects := []string{
			advisory + "MSG_NAKED.*." + durable,
			advisory + "MSG_TERMINATED.*." + durable,
		}
		for n := 2; n <= limit; n++ {
			subjects = append(subjects, "$JS.ACK.*."+durable+"."+strconv.Itoa(n)+".>")
		}
		for _, subject := range subjects {
			sub, err := b.conn.Subscribe(subject, w.capture)
			if err != nil {
				return nil, errors.Join(err, unsubscribe(w.subs))
			}
			w.subs = append(w.subs, sub)
		}
	}
	if err := b.conn.FlushTimeout(5 * time.Second); err != nil {
		return nil, errors.Join(err, unsubscribe(w.subs))
	}
	w.mu.Lock()
	w.events.Since = clk.Now()
	w.events.Subjects = len(w.subs)
	w.mu.Unlock()
	return w, nil
}

func (w *writerMonitor) capture(m *nats.Msg) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.err != nil {
		return
	}
	switch {
	case strings.HasPrefix(m.Subject, advisory+"MSG_NAKED."):
		w.err = w.events.captureNAK(m)
	case strings.HasPrefix(m.Subject, "$JS.ACK."):
		w.err = w.events.captureACK(m, w.clk.Now())
	case strings.HasPrefix(m.Subject, advisory+"MSG_TERMINATED."):
		w.err = w.events.captureEviction(m)
	default:
		w.err = invalid("收到未登记的观测消息 %s", m.Subject)
	}
}

func (e *writerEvents) captureNAK(m *nats.Msg) error {
	var v writerDelivery
	if json.Unmarshal(m.Data, &v) != nil || v.Sequence == 0 || v.Delivered == 0 || v.Time.IsZero() ||
		m.Subject != advisory+"MSG_NAKED."+v.Stream+"."+v.Consumer {
		return invalid("NAK 通告缺少完整投递元数据")
	}
	if v.Attempts != 1 || len(e.NAK) >= maxWriterNAK {
		return failed("写入消息重复 NAK 或超过开路前最大批容量")
	}
	e.NAK = append(e.NAK, v)
	return nil
}

func (e *writerEvents) captureACK(m *nats.Msg, at time.Time) error {
	v, err := retryAck(m.Subject, at)
	switch {
	case err != nil:
		return err
	case v.Attempts != 2:
		return failed("%s/%s 流序号 %d 被投递 %d 次", v.Stream, v.Consumer, v.Sequence, v.Attempts)
	case string(m.Data) == "+WPI":
		return nil // 处理中的续期没有完成确认。
	case string(m.Data) != "+ACK" || len(e.ACK) >= maxWriterNAK:
		return failed("写入补投未正常确认或超过开路前最大批容量")
	}
	e.ACK = append(e.ACK, v)
	return nil
}

// JetStream 的 DiscardOld 也为尚未确认的消息发终止通告。只保留固定服务端原因，
// 与 TRACE 的恢复前流首序号交叉检查。应用主动 Term 和其余任何终止均失败。
const (
	traceUnacked = "Unacknowledged message was deleted"
	traceLimits  = "Message deleted by stream limits"
)

func (e *writerEvents) captureEviction(m *nats.Msg) error {
	var item traceEviction
	if json.Unmarshal(m.Data, &item) != nil || m.Subject != advisory+"MSG_TERMINATED."+item.Stream+"."+item.Consumer {
		return invalid("终止通告元数据无效")
	}
	if item.Consumer != traceWriter || item.Reason != traceUnacked && item.Reason != traceLimits {
		return failed("写入消息非 TRACE 容量淘汰而终止")
	}
	// 每个分区的 MaxAckPending 为 6064，最多容许三副本各通告一次。
	if len(e.Evictions) >= partitions*6064*3 {
		return invalid("TRACE 淘汰通告超过在途消息上限")
	}
	e.Evictions = append(e.Evictions, item)
	return nil
}

func retryAck(subject string, at time.Time) (writerDelivery, error) {
	// $JS.ACK.<stream>.<consumer>.<delivery count>.<stream seq>.<consumer seq>.<published ns>.<pending>
	fields := strings.Split(subject, ".")
	if len(fields) != 9 || fields[0] != "$JS" || fields[1] != "ACK" {
		return writerDelivery{}, invalid("JetStream 补投 ACK 主题格式未知")
	}
	v := writerDelivery{Stream: fields[2], Consumer: fields[3], Time: at}
	for i, dest := range []*uint64{&v.Attempts, &v.Sequence, &v.Delivered} {
		n, err := strconv.ParseUint(fields[4+i], 10, 64)
		if err != nil || n == 0 {
			return writerDelivery{}, invalid("JetStream 补投 ACK 序号无效")
		}
		*dest = n
	}
	return v, nil
}

// Flush 确认服务端往返，Barrier 再等待本地已入队事件回调处理完毕。
func (w *writerMonitor) collect(ctx context.Context, conn *nats.Conn) (writerEvents, error) {
	if err := conn.FlushTimeout(5 * time.Second); err != nil {
		return writerEvents{}, err
	}
	done := make(chan struct{})
	if err := conn.Barrier(func() { close(done) }); err != nil {
		return writerEvents{}, err
	}
	select {
	case <-ctx.Done():
		return writerEvents{}, ctx.Err()
	case <-done:
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if !conn.IsConnected() || conn.Stats().Reconnects != 0 || conn.LastError() != nil {
		return writerEvents{}, invalid("NATS 写入投递观测连接中断或出错")
	}
	for _, sub := range w.subs {
		if !sub.IsValid() {
			return writerEvents{}, invalid("NATS 投递观测订阅提前关闭")
		}
	}
	events := w.events
	events.Until = w.clk.Now()
	return events, w.err
}
