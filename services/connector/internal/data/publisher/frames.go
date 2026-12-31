package publisher

import (
	"context"
	"errors"

	"github.com/nats-io/nats.go"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	framelog "github.com/linxin2429/Starling/pkg/mq/telemetry"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

// Frames 把常规遥测合成帧，写入遥测原始日志（遥测日志设计 §4.1）。
type Frames struct {
	client  Async
	builder *mq.Builder
	log     *telemetry.Logger
	metrics *framelog.Metrics
}

// NewFrames 与逐条上行共用异步发布端口和 ce-source。
func NewFrames(client Async, clk clock.Clock, log *telemetry.Logger, m *framelog.Metrics) *Frames {
	return &Frames{client: client, builder: mq.NewBuilder("connector", clk, nil), log: log, metrics: m}
}

// Encode 固定信封的字节。校验失败时由逐条路径统一记录，这里只返回错误。
func (*Frames) Encode(ctx context.Context, e *biz.Envelope) (biz.FrameEntry, error) {
	v := envelope(e)
	if err := validate(v); err != nil {
		return biz.FrameEntry{}, err
	}
	raw, err := proto.Marshal(v)
	if err != nil {
		return biz.FrameEntry{}, errors.Join(biz.ErrInvalidEnvelope, err)
	}
	entry := biz.FrameEntry{Envelope: raw}
	if trace.SpanContextFromContext(ctx).IsSampled() {
		h := make(nats.Header, 1)
		mq.InjectTrace(ctx, h)
		entry.Traceparent = h.Get(mq.HeaderTraceparent)
	}
	return entry, nil
}

// Seal 按接收次序合成一帧并分配帧编号。
func (p *Frames) Seal(ctx context.Context, partition int, entries []biz.FrameEntry) (biz.Frame, error) {
	list := make([]*eventv1.UplinkFrameEntry, len(entries))
	for i := range entries {
		list[i] = &eventv1.UplinkFrameEntry{Envelope: entries[i].Envelope, Traceparent: entries[i].Traceparent}
	}
	msg, err := framelog.BuildUplink(ctx, p.builder, idgen.New(), partition, list)
	if err != nil {
		p.log.ErrorContext(ctx, "遥测帧编码失败", "partition", partition, "entries", len(entries), "error", err)
		return nil, err
	}
	p.metrics.Frame("connector", len(entries), len(msg.Data))
	return &sealed{client: p.client, msg: msg}, nil
}

// sealed 是编码完成的一帧。重试沿用同一条消息，服务端按 Nats-Msg-Id 去重，不会写入两次。
type sealed struct {
	client Async
	msg    *nats.Msg
}

// Send 仅做一次尝试。
func (f *sealed) Send(ctx context.Context) <-chan error { return send(ctx, f.client, f.msg) }
