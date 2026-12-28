package ingest

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"buf.build/go/protovalidate"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
)

// ReceiptConfig 取自已激活的源流清单。只有真实处理上行的池才可列入。
type ReceiptConfig struct {
	Epoch       string
	Partitions  int
	ScriptPools []string
}

// Build 为同一来源的成功序号构造不带租户头的处理凭证。确认不明时应原样重发该消息。
func (c ReceiptConfig) Build(
	ctx context.Context, b *mq.Builder, batch *eventv1.IngestReceiptBatch,
) (*nats.Msg, error) {
	if b == nil {
		return nil, ErrInvalid
	}
	subject, err := c.subject(batch)
	if err != nil {
		return nil, err
	}
	id, err := idgen.Parse(batch.GetMid())
	if err != nil {
		return nil, fmt.Errorf("%w: 凭证批次 ID 无效", ErrInvalid)
	}
	msg, err := b.Build(ctx, &mq.Event{Subject: subject, Type: mq.CETypeIngestConfirmed, ID: id, Payload: batch})
	if err != nil {
		return nil, fmt.Errorf("ingest: 构造凭证消息: %w", err)
	}
	if err := checkReceipt(msg.Header, msg.Data, batch.GetMid()); err != nil {
		return nil, err
	}
	return msg, nil
}

// Decode 核对实际 subject、原始头、批次身份及全部序号。消费者必须先核实实际投递流。
// 序号之间允许空洞，服务端只能合入列出的位，不能据最大序号推进整个范围。
func (c ReceiptConfig) Decode(msg *mq.Message) (*eventv1.IngestReceiptBatch, error) {
	if msg == nil || len(msg.Data) > 4096 {
		return nil, ErrInvalid
	}
	var batch eventv1.IngestReceiptBatch
	if err := proto.Unmarshal(msg.Data, &batch); err != nil {
		return nil, fmt.Errorf("%w: 解码处理凭证: %w", ErrInvalid, err)
	}
	if !uniqueReceiptFields(msg.Data) {
		return nil, fmt.Errorf("%w: 凭证来源或唯一字段含糊", ErrInvalid)
	}
	subject, err := c.subject(&batch)
	if err != nil {
		return nil, err
	}
	if msg.Subject != subject {
		return nil, fmt.Errorf("%w: 处理凭证路由与实际来源不符", ErrInvalid)
	}
	if err := checkReceipt(msg.Header, msg.Data, batch.GetMid()); err != nil {
		return nil, err
	}
	return &batch, nil
}

// 同一个 oneof 的第二次赋值会让 protobuf 静默丢弃第一次来源，uint32 也会截断超宽值。
// 在原始字节上排除这两种歧义，允许重复向量采用分段或非 packed 表示。
func uniqueReceiptFields(data []byte) bool {
	var seen [9]bool
	for len(data) != 0 {
		num, _, n := protowire.ConsumeField(data)
		if n <= 0 || num < 1 || num > 8 {
			return false
		}
		if num == 3 || num == 4 {
			_, _, tagSize := protowire.ConsumeTag(data)
			v, size := protowire.ConsumeVarint(data[tagSize:n])
			if size <= 0 || v >= maxPartitions {
				return false
			}
		}
		if num == 5 {
			num = 4 // source_partition 与 script_pool 共用同一份来源。
		}
		if seen[num] && num != 6 && num != 8 {
			return false
		}
		seen[num] = true
		data = data[n:]
	}
	return true
}

func (c ReceiptConfig) subject(batch *eventv1.IngestReceiptBatch) (string, error) {
	if c.Partitions < 1 || c.Partitions > maxPartitions || !validID(c.Epoch) || !validID(batch.GetMid()) ||
		c.Epoch != batch.GetSourceEpoch() || len(batch.GetMaxEventSeq()) != c.Partitions ||
		len(batch.ProtoReflect().GetUnknown()) != 0 {
		return "", fmt.Errorf("%w: 处理凭证缺少匹配的批次、代或上界向量", ErrInvalid)
	}
	subject, err := c.route(batch)
	if err != nil {
		return "", err
	}
	if err := protovalidate.Validate(batch); err != nil {
		return "", fmt.Errorf("%w: 校验处理凭证: %w", ErrInvalid, err)
	}
	if !slices.IsSorted(batch.GetSourceSequences()) {
		return "", fmt.Errorf("%w: 处理序号必须按升序排列", ErrInvalid)
	}
	return subject, nil
}

func (c ReceiptConfig) route(batch *eventv1.IngestReceiptBatch) (string, error) {
	switch source := batch.GetSource().(type) {
	case *eventv1.IngestReceiptBatch_SourcePartition:
		if source != nil && batch.GetSourceKind() == eventv1.IngestReceiptBatch_SOURCE_KIND_UPLINK &&
			int(source.SourcePartition) < c.Partitions {
			return mq.IngestReceiptSubject(int(source.SourcePartition)), nil
		}
	case *eventv1.IngestReceiptBatch_ScriptPool:
		if source != nil && batch.GetSourceKind() == eventv1.IngestReceiptBatch_SOURCE_KIND_SCRIPT_RETRY &&
			batch.GetMaxRetrySeq() == 0 && slices.Contains(c.ScriptPools, source.ScriptPool) {
			return mq.IngestScriptReceiptSubject, nil
		}
	}
	return "", fmt.Errorf("%w: 缺少来源或脚本池未登记", ErrInvalid)
}

func checkHeaderFields(h nats.Header) error {
	// 平台消息要求真正缺席。即使值为空、重复或大小写不同，也不能视为没有租户。
	for k, values := range h {
		if len(values) != 1 || strings.ContainsAny(values[0], "\r\n") {
			return fmt.Errorf("%w: 处理凭证携带受限或重复头", ErrInvalid)
		}
		switch k {
		case mq.HeaderID, mq.HeaderMsgID, mq.HeaderTime, mq.HeaderType, mq.HeaderSource, mq.HeaderSpecVersion,
			mq.HeaderContentType, mq.HeaderTraceparent, mq.HeaderTracestate, "baggage":
		case jetstream.ExpectedStreamHeader:
			if values[0] != mq.StreamIngestReceipts {
				return ErrInvalid
			}
		default:
			return fmt.Errorf("%w: 处理凭证携带受限头", ErrInvalid)
		}
	}
	return nil
}

func checkReceipt(h nats.Header, data []byte, mid string) error {
	if err := checkHeaderFields(h); err != nil {
		return err
	}
	wire := nats.Msg{Header: h, Data: data}
	if wire.Size() > 4096 {
		return fmt.Errorf("%w: 凭证与消息头合计超过 4 KiB", ErrInvalid)
	}
	if h.Get(mq.HeaderID) != mid || h.Get(mq.HeaderMsgID) != mid ||
		h.Get(mq.HeaderType) != mq.CETypeIngestConfirmed || h.Get(mq.HeaderSource) != mq.SourceOf("processor") ||
		h.Get(mq.HeaderSpecVersion) != mq.SpecVersion || h.Get(mq.HeaderContentType) != mq.ContentTypeProto {
		return fmt.Errorf("%w: 处理凭证缺少匹配的传输身份", ErrInvalid)
	}
	raw := h.Get(mq.HeaderTime)
	t, err := time.Parse(mq.TimeLayout, raw)
	if err != nil || t.IsZero() || raw != t.UTC().Format(mq.TimeLayout) {
		return fmt.Errorf("%w: 处理凭证时间不是 UTC 毫秒", ErrInvalid)
	}
	return nil
}
