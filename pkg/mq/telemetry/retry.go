package telemetry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/pkg/mq"
)

// MaxAttempts 是一条未决的重试上限。次数保存在读者的数据库中，服务端不限制投递次数。
const MaxAttempts = 8

// HeaderRecord 是死信中一条记录在原始日志的位置，格式与 HeaderThrough 相同，last 恒为 0。
// 死信正文只有事件，重放时须据它还原记录的来源。
const HeaderRecord = "Iot-Record"

// RetryDurable 返回读者的重试消费者名。
func RetryDurable(reader string) string { return reader + "-retry" }

// retryPending 是重试消费者在途消息数的下限。
const retryPending = 256

// RetryPending 返回重试消费者的在途上限，每个分区至少有一个名额。
func RetryPending(partitions int) int { return max(retryPending, partitions) }

// OpenLimit 返回一个分区允许的未决数。全部分区合计不超过在途上限，因此每条未决都能及时重试，
// 一个分区或一台设备持续失败不会占用其他分区的名额。
func OpenLimit(partitions int) int { return RetryPending(partitions) / max(partitions, 1) }

// Diverter 把处理失败的记录写入重试流和死信流。
type Diverter struct {
	js      jetstream.JetStream
	log     *Log
	service string
}

// NewDiverter 创建转存端口。service 用于死信的 subject。
func NewDiverter(c *mq.Conn, l *Log, service string) *Diverter {
	return &Diverter{js: c.JetStream(), log: l, service: service}
}

func retryID(reader string, epoch uuid.UUID, partition int, frame uint64, replay int) string {
	return "telretry-" + reader + "-" + idgen.Compact(epoch) + "-" + strconv.Itoa(partition) + "-" +
		strconv.FormatUint(frame, 10) + "-r" + strconv.Itoa(replay)
}

// Divert 把一帧中失败的记录合成一条写入重试流。编号固定，重复写入返回原来的序号。
func (d *Diverter) Divert(
	ctx context.Context, reader string, partition int, f *Frame, items []Failure,
) (Open, error) {
	o := Open{Frame: f.Sequence}
	list := make([]*eventv1.TelemetryRetryItem, len(items))
	for i, item := range items {
		index := int32(item.Index) //nolint:gosec // 帧长限制了条数
		list[i] = &eventv1.TelemetryRetryItem{Index: index, Record: f.GetRecords()[item.Index]}
		o.Tenants = append(o.Tenants, item.TenantID)
	}
	o.Tenants = distinct(o.Tenants)
	msg, err := d.log.BuildRetry(ctx, reader, partition, f.Sequence, 0, list)
	if err != nil {
		return Open{}, err
	}
	ack, err := d.js.PublishMsg(ctx, msg, jetstream.WithExpectStream(mq.StreamTelemetryRetry))
	if err != nil {
		return Open{}, fmt.Errorf("telemetry: 写入重试流: %w", err)
	}
	o.RetrySeq = ack.Sequence
	return o, nil
}

func distinct(ids []uuid.UUID) []uuid.UUID {
	slices.SortFunc(ids, func(a, b uuid.UUID) int { return slices.Compare(a[:], b[:]) })
	return slices.Compact(ids)
}

// BuildRetry 构造一条重试消息。replay 大于 0 表示死信重放，编号随之变化，不会被去重窗口丢掉。
func (l *Log) BuildRetry(ctx context.Context, reader string, partition int, frame uint64, replay int,
	items []*eventv1.TelemetryRetryItem,
) (*nats.Msg, error) {
	if frame == 0 || frame > math.MaxInt64 || partition < 0 || partition >= l.partitions {
		return nil, ErrCorrupt
	}
	id := retryID(reader, l.epoch, partition, frame, replay)
	if replay > 0 {
		// 同一帧的多条死信分别重放，编号须包含记录下标。
		id += "-" + strconv.Itoa(int(items[0].GetIndex()))
	}
	return build(ctx, l.builder, &mq.Event{
		ID: uuid.NewSHA1(l.epoch, []byte(id)), MsgID: id,
		Subject: mq.TelemetryRetrySubject(reader, partition), Type: mq.CETypeTelemetryDiverted,
	}, &eventv1.TelemetryRetry{
		Reader: reader, SourceEpoch: l.epoch.String(), Partition: int32(partition), //nolint:gosec // 分区不超过 512
		FrameSequence: int64(frame), Items: items, Replay: int32(replay), //nolint:gosec // 重放次数由任务限制
	})
}

// DeadLetter 把一条记录写入死信流。编号包含记录下标，同一帧的多条死信都能保存。
func (d *Diverter) DeadLetter(
	ctx context.Context, reader string, partition int, frame uint64, item *eventv1.TelemetryRetryItem,
	replay, delivered int, reason string,
) error {
	stream := mq.PartitionStreamName(mq.StreamTelemetry, partition)
	msg := &mq.Message{
		Subject: mq.TelemetrySubject(partition), Header: nats.Header{}, Data: item.GetRecord().GetEvent(),
	}
	if full, _, err := Expand(partition, d.log.partitions, item.GetRecord()); err == nil {
		msg = full
	}
	at := Source{Sequence: item.GetRecord().GetSequence(), Index: item.GetRecord().GetIndex()}
	msg.Header[HeaderRecord] = []string{at.String()}
	return d.publishDead(ctx, reader, deadLetter{
		stream: stream, sequence: frame, index: int(item.GetIndex()), replay: replay,
		delivered: delivered, reason: reason,
	}, msg)
}

// DeadUplink 把处理器隔离的一条信封写入死信流。消息头还原为 UPLINK 上的取值，修复后重放到 UPLINK。
func (d *Diverter) DeadUplink(
	ctx context.Context, consumer string, partition int, at Source, msg *mq.Message, reason string,
) error {
	return d.publishDead(ctx, consumer, deadLetter{
		stream:   mq.PartitionStreamName(mq.StreamTelemetryRaw, partition),
		sequence: uint64(max(at.Sequence, 0)), index: int(at.Index), delivered: 1, reason: reason,
	}, msg)
}

type deadLetter struct {
	stream        string
	sequence      uint64
	index, replay int
	delivered     int
	reason        string
}

func (d *Diverter) publishDead(ctx context.Context, consumer string, v deadLetter, msg *mq.Message) error {
	h := make(nats.Header, len(msg.Header)+9)
	for k, value := range msg.Header {
		h[k] = value
	}
	id := "dlq-" + v.stream + "-" + strconv.FormatUint(v.sequence, 10) + "-" + strconv.Itoa(v.index) + "-" + consumer
	if v.replay > 0 {
		id += "-r" + strconv.Itoa(v.replay)
		h[mq.HeaderReplay] = []string{strconv.Itoa(v.replay)}
	}
	for _, kv := range [...][2]string{
		{mq.HeaderMsgID, id},
		{mq.HeaderDLQStream, v.stream},
		{mq.HeaderDLQConsumer, consumer},
		{mq.HeaderDLQSubject, msg.Subject},
		{mq.HeaderDLQSequence, strconv.FormatUint(v.sequence, 10)},
		{mq.HeaderDLQIndex, strconv.Itoa(v.index)},
		{mq.HeaderDLQDelivered, strconv.Itoa(v.delivered)},
		{mq.HeaderDLQReason, v.reason},
		{mq.HeaderDLQTime, d.log.clock.Now().UTC().Format(mq.TimeLayout)},
	} {
		h[kv[0]] = []string{kv[1]}
	}
	_, err := d.js.PublishMsg(ctx, &nats.Msg{
		Subject: mq.DLQSubject(d.service, consumer), Header: h, Data: msg.Data,
	}, jetstream.WithExpectStream(mq.StreamDLQ))
	if err != nil {
		return fmt.Errorf("telemetry: 写入死信: %w", err)
	}
	return nil
}

// Retry 是一次重试的内容。
type Retry struct {
	Record
	Replay int
	Items  []*eventv1.TelemetryRetryItem
}

// Abandoner 为不再重试的记录登记覆盖缺口。
type Abandoner interface {
	// Abandon 在死信写入后调用。中途退出后会以相同的内容再次调用，结果必须相同。
	Abandon(ctx context.Context, r *Retry, items []*eventv1.TelemetryRetryItem) error
}

// RetryHandler 处理重试流中的记录。
type RetryHandler interface {
	// Retry 返回仍然失败的 Items 下标。依赖整体故障时返回错误，不计入次数。
	Retry(ctx context.Context, r *Retry) (failed []int, err error)
	// Replayed 在死信重放成功后调用。
	Replayed(ctx context.Context, r *Retry) error
}

// Diversion 是读者处置失败记录的方式：转存重试，或写入死信并登记缺口。
type Diversion struct {
	*Diverter
	Abandoner
}

// discard 把一帧中的记录直接写入死信并登记缺口。
func (d *Diversion) discard(ctx context.Context, reader string, partition int, f *Frame, items []Failure) error {
	r := Retry{Record: Record{Reader: reader, Partition: partition, Frame: f.Sequence}}
	reason := mq.DLQReasonPermanent
	for _, v := range items {
		index := int32(v.Index) //nolint:gosec // 帧长限制了条数
		r.Items = append(r.Items, &eventv1.TelemetryRetryItem{Index: index, Record: f.GetRecords()[v.Index]})
		if !v.Permanent {
			reason = mq.DLQReasonMaxDeliver
		}
	}
	return d.abandon(ctx, &r, r.Items, 1, reason)
}

func (d *Diversion) abandon(
	ctx context.Context, r *Retry, items []*eventv1.TelemetryRetryItem, delivered int, reason string,
) error {
	for _, v := range items {
		if err := d.DeadLetter(ctx, r.Reader, r.Partition, r.Frame, v, r.Replay, delivered, reason); err != nil {
			return err
		}
	}
	return d.Abandon(ctx, r, items)
}

// Retrier 消费一个读者的重试消息。
type Retrier struct {
	Reader  string
	Log     *Log
	Journal Journal
	Handler RetryHandler
	Divert  *Diverter
	// Abandoner 为空时只接受死信重放，用于不转存的读者。
	Abandoner Abandoner
	Metrics   *Metrics
	Logger    *slog.Logger
}

// Spec 返回重试消费者的配置。
func (r *Retrier) Spec() mq.ConsumerSpec {
	spec := RetrySpec(r.Reader, r.Log.partitions)
	spec.Service, spec.Handler = r.Divert.service, r.handle
	return spec
}

// RetrySpec 返回一个读者的重试消费者参数。部署工具按它预建，与服务使用的必须相同，否则服务启动时会改写配置。
// 服务端不限投递次数：上限一旦用尽，消息会留在流中却不再投递，消费者恰好在最后一次投递时退出就没有人关闭未决，
// 窗口会一直等待。
func RetrySpec(reader string, partitions int) mq.ConsumerSpec {
	return mq.ConsumerSpec{
		Durable: RetryDurable(reader), Streams: []string{mq.StreamTelemetryRetry},
		FilterSubjects: []string{mq.TelemetryRetryFilter(reader)}, AckWait: time.Minute,
		HandlerTimeout: 40 * time.Second, Unlimited: true, MaxAckPending: RetryPending(partitions),
		BatchSize: 4, Concurrency: 4, DisableAdvisory: true,
	}
}

func (r *Retrier) decode(d *mq.Delivery) (*Retry, error) {
	var m eventv1.TelemetryRetry
	if err := decode(&d.Message, mq.CETypeTelemetryDiverted, &m); err != nil {
		return nil, err
	}
	p := int(m.GetPartition())
	if m.GetReader() != r.Reader || p >= r.Log.partitions || d.Subject != mq.TelemetryRetrySubject(r.Reader, p) {
		return nil, ErrCorrupt
	}
	if m.GetSourceEpoch() != r.Log.epoch.String() {
		return nil, ErrEpoch
	}
	return &Retry{
		Record: Record{Reader: r.Reader, Partition: p, Frame: uint64(max(m.GetFrameSequence(), 0))},
		Replay: int(m.GetReplay()), Items: m.GetItems(),
	}, nil
}

const waitDelay = time.Second

func (r *Retrier) handle(ctx context.Context, d *mq.Delivery) error {
	item, err := r.decode(d)
	if err != nil {
		return mq.Permanent(err)
	}
	if item.Replay > 0 {
		return r.replay(ctx, item)
	}
	if r.Abandoner == nil {
		return mq.Permanent(fmt.Errorf("%w: 读者 %s 不转存记录", ErrCorrupt, r.Reader))
	}
	attempt, err := r.Journal.Begin(ctx, item.Record)
	if err != nil {
		return mq.Retry(err, waitDelay)
	}
	if attempt.Closed {
		return nil
	}
	if attempt.Count > MaxAttempts {
		// 之前的尝试使进程退出，或结束时连次数也没能归还，不知道哪些记录已经写成功。全部转入死信，
		// 其中已写成功的会多登记一次缺口。
		return r.abandon(ctx, item, item.Items, attempt.Count)
	}
	failed, err := r.Handler.Retry(ctx, item)
	if err != nil {
		return r.refund(ctx, item, err, retryMax)
	}
	if len(failed) == 0 {
		if err := r.Journal.Close(ctx, item.Record); err != nil {
			return mq.Retry(err, waitDelay)
		}
		return nil
	}
	if attempt.Count < MaxAttempts {
		return mq.Retry(fmt.Errorf("telemetry: %d 条记录仍未写成功", len(failed)),
			mq.DefaultBackoff().Delay(uint64(max(attempt.Count, 0))))
	}
	items := make([]*eventv1.TelemetryRetryItem, len(failed))
	for i, k := range failed {
		items[i] = item.Items[k]
	}
	if err := r.abandon(ctx, item, items, attempt.Count); err != nil {
		// 归还次数后重新尝试，已写成功的记录不会转入死信。
		return r.refund(ctx, item, err, waitDelay)
	}
	return nil
}

// refund 归还本次计数后要求重投。ctx 可能已超时，因此使用独立的时限。
func (r *Retrier) refund(ctx context.Context, item *Retry, cause error, delay time.Duration) error {
	call, cancel := context.WithTimeout(context.WithoutCancel(ctx), journalBudget)
	defer cancel()
	return mq.Retry(errors.Join(cause, r.Journal.Refund(call, item.Record)), delay)
}

// replay 处理死信重放。原未决早已关闭，次数由死信重放任务控制，失败时重新进入死信。
func (r *Retrier) replay(ctx context.Context, item *Retry) error {
	failed, err := r.Handler.Retry(ctx, item)
	if err != nil {
		return mq.Retry(err, retryMax)
	}
	for _, k := range failed {
		if err := r.Divert.DeadLetter(ctx, r.Reader, item.Partition, item.Frame, item.Items[k],
			item.Replay, 1, mq.DLQReasonMaxDeliver); err != nil {
			return mq.Retry(err, waitDelay)
		}
	}
	if len(failed) > 0 {
		return nil
	}
	if err := r.Handler.Replayed(ctx, item); err != nil {
		return mq.Retry(err, waitDelay)
	}
	return nil
}

// abandon 先写死信和缺口，再关闭未决。中途退出时未决仍然打开，重投会用相同的编号补齐。
func (r *Retrier) abandon(ctx context.Context, item *Retry, items []*eventv1.TelemetryRetryItem, count int) error {
	d := Diversion{Diverter: r.Divert, Abandoner: r.Abandoner}
	if err := d.abandon(ctx, item, items, count, mq.DLQReasonMaxDeliver); err != nil {
		return mq.Retry(err, waitDelay)
	}
	if err := r.Journal.Close(ctx, item.Record); err != nil {
		return mq.Retry(err, waitDelay)
	}
	if r.Metrics != nil {
		r.Metrics.exhausted.WithLabelValues(r.Reader).Add(float64(len(items)))
	}
	if r.Logger != nil {
		r.Logger.ErrorContext(ctx, "遥测记录用尽重试次数，已转入死信", "reader", r.Reader, "partition", item.Partition,
			"frame", item.Frame, "records", len(items), "attempts", count, log.Err(errors.New(mq.DLQReasonMaxDeliver)))
	}
	return nil
}
