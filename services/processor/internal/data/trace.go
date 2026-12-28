package data

import (
	"context"
	"hash/crc32"

	"github.com/google/uuid"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

// traceBatchBytes 取 MQ-24 的建议值。每条追踪至少约 150 字节，条数因此不会达到契约上限。
const traceBatchBytes = 64 << 10

// traceBatch 是分区与租户都相同的一组追踪，对应一条消息。
type traceBatch struct {
	partition int
	first     *biz.MessageTrace
	body      eventv1.MessageTraceBatch
	size      int
	digest    uint32
}

func (b *traceBatch) add(tr *biz.MessageTrace, msg *eventv1.MessageTrace, size int) {
	b.body.Traces = append(b.body.Traces, msg)
	b.size += size
	b.digest = crc32.Update(b.digest, crc32.IEEETable, tr.MID[:])
}

// id 由全部 mid 按次序派生。组成不同的消息即使第一条相同，也不会被去重窗口误判为重复。
func (b *traceBatch) id() uuid.UUID {
	if len(b.body.Traces) == 1 {
		return b.first.MID
	}
	return idgen.Derive(b.first.MID, max(1, b.digest))
}

// groupTraces 按（分区, 租户）合并，保持输入次序，超过上限时另起一条。
func groupTraces(traces []biz.MessageTrace, partitions int) []*traceBatch {
	type key struct {
		partition int
		tenant    uuid.UUID
	}
	var batches []*traceBatch
	open := make(map[key]*traceBatch)
	for i := range traces {
		tr := &traces[i]
		msg := traceMessage(tr)
		size := protowire.SizeTag(1) + protowire.SizeBytes(proto.Size(msg))
		k := key{mq.Partition(tr.DeviceID, partitions), tr.TenantID}
		b := open[k]
		if b == nil || b.size+size > traceBatchBytes {
			b = &traceBatch{partition: k.partition, first: tr}
			open[k] = b
			batches = append(batches, b)
		}
		b.add(tr, msg, size)
	}
	return batches
}

// Trace 只尝试一次。辅助流没有空位时不能阻塞设备事件的发布，丢失的追踪按条计数。
func (p *Publisher) Trace(ctx context.Context, traces []biz.MessageTrace) {
	for _, b := range groupTraces(traces, len(p.events.names)) {
		p.publishTraces(ctx, b)
	}
}

func (p *Publisher) publishTraces(ctx context.Context, b *traceBatch) {
	count := float64(len(b.body.Traces))
	lost := p.metrics.bestEffort.WithLabelValues("trace")
	select {
	case p.trace <- struct{}{}:
	default:
		lost.Add(count)
		return
	}
	finish := func(_ mq.PubAck, err error) {
		defer p.release(p.trace)
		if err != nil {
			lost.Add(count)
		}
	}
	if p.draining.Load() || p.blocked != nil && p.blocked() {
		finish(mq.PubAck{}, biz.ErrProcessing)
		return
	}
	// 只有一条时沿用信封的链路，多条时使用本批的 span，它已链接到各条信封。
	parent := b.first.TraceParent
	if count > 1 {
		parent = nil
	}
	ctx = messageContext(ctx, parent)
	msg, err := p.builder.Build(ctx, &mq.Event{
		Subject: mq.TraceSubject(b.partition), Type: mq.CETypeMessageTraced, ID: b.id(),
		Time: b.first.ReceiveTime, Tenant: b.first.TenantID, Payload: &b.body,
	})
	if err == nil {
		_, err = p.pub.PublishMsgAsync(ctx, msg, mq.WithOnDone(finish))
	}
	if err != nil {
		finish(mq.PubAck{}, err)
	}
}
