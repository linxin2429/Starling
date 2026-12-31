// Package publisher 将接入领域事件编码并校验后异步提交到 UPLINK 或 TRACE。
package publisher

import (
	"context"
	"errors"
	"fmt"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

// Async 由 mq.Publisher 实现，提交后的超时由异步发布器控制。
type Async interface {
	PublishMsgAsync(ctx context.Context, msg *nats.Msg, opts ...mq.PubOption) (*mq.PubFuture, error)
}

// Publisher 复用应用的 NATS 连接与 CloudEvents 构造器。
type Publisher struct {
	client     Async
	builder    *mq.Builder
	partitions int
	log        *telemetry.Logger
}

// New 采用既有接入服务的 ce-source。
func New(client Async, partitions int, clk clock.Clock, log *telemetry.Logger) *Publisher {
	return &Publisher{client: client, builder: mq.NewBuilder("connector", clk, nil), partitions: partitions, log: log}
}

// Partition 返回该设备的固定事件分区。
func (p *Publisher) Partition(id uuid.UUID) int { return mq.Partition(id, p.partitions) }

// Publish 仅做一次尝试，不自行重试或等待确认。
func (p *Publisher) Publish(ctx context.Context, e *biz.Envelope) <-chan error {
	return p.submit(ctx, &mq.Event{
		ID: e.ID, Tenant: e.Session.TenantID, Time: e.Message.Received,
		Subject: mq.UplinkSubject(p.Partition(e.Session.DeviceID)), Type: mq.CETypeUplinkReceived, Payload: envelope(e),
	})
}

// PublishReaped 只使用注册表条目生成离线信封。节点索引记录的过期时间保证跨领导者防抖起点不变。
func (p *Publisher) PublishReaped(ctx context.Context, s biz.Session, expired time.Time) <-chan error {
	e := biz.NewEnvelope(s, biz.DisconnectEvent, expired)
	e.Reason = biz.NodeDown
	return p.Publish(ctx, e)
}

// Trace 以独立事件类型写追踪流。连接和断开记录的 ID 来自对应信封。
func (p *Publisher) Trace(ctx context.Context, t *biz.Trace) <-chan error {
	return p.submit(ctx, &mq.Event{
		ID: t.ID, Tenant: t.Session.TenantID, Time: t.Occurred,
		Subject: mq.TraceSubject(p.Partition(t.Session.DeviceID)), Type: mq.CETypeConnectionTraced,
		Payload: connectionTrace(t),
	})
}

func (p *Publisher) submit(ctx context.Context, event *mq.Event) <-chan error {
	if err := validate(event.Payload); err != nil {
		p.log.ErrorContext(ctx, "接入事件未通过契约校验", "mid", event.ID.String(), "type", event.Type, "error", err)
		return failed(err)
	}
	msg, err := p.builder.Build(ctx, event)
	if err != nil {
		return failed(err)
	}
	return send(ctx, p.client, msg)
}

func failed(err error) <-chan error {
	done := make(chan error, 1)
	done <- err
	return done
}

// send 提交一条已构造的消息，结果通道总是有且仅有一个值。
func send(ctx context.Context, client Async, msg *nats.Msg) <-chan error {
	done := make(chan error, 1)
	finish := func(_ mq.PubAck, err error) {
		if errors.Is(err, mq.ErrPendingLimit) {
			err = errors.Join(biz.ErrPending, err)
		}
		done <- err
	}
	if _, err := client.PublishMsgAsync(ctx, msg, mq.WithOnDone(finish)); err != nil {
		finish(mq.PubAck{}, err)
	}
	return done
}

func validate(payload proto.Message) error {
	err := protovalidate.Validate(payload)
	if err == nil {
		return nil
	}
	if validation, ok := errors.AsType[*protovalidate.ValidationError](err); ok {
		for _, v := range validation.Violations {
			return fmt.Errorf("%w: %s", biz.ErrInvalidEnvelope, v.Proto.GetRuleId())
		}
	}
	return biz.ErrInvalidEnvelope
}
