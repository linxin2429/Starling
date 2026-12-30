package data

import (
	"context"
	"crypto/sha256"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

const (
	outputsField  = 16
	subjectsField = 34
)

// 单输出没有多份正文同时驻留的问题，可以直接使用确定性编码。
func marshalSingle(ctx context.Context, p *eventv1.ProcessingPlan, payload proto.Message, n int) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	enc := proto.MarshalOptions{Deterministic: true}
	out := p.Outputs[0]
	body, err := enc.Marshal(payload)
	if err != nil || len(body) != len(out.Body) {
		return nil, biz.ErrEventInvalid
	}
	sum := sha256.Sum256(body)
	out.Body, out.Digest = body, sum[:]
	data, err := enc.Marshal(p)
	if err != nil || len(data) != n {
		return nil, biz.ErrEventInvalid
	}
	return data, nil
}

// marshalPlan 输出与确定性 protobuf 一致的字段顺序。先写清单前部，逐条编码正文后
// 立即放进已计入预算的最终缓冲，最后写清单后部，不同时保留两份完整批量主体。
func (s *planSession) marshalPlan(ctx context.Context, p *eventv1.ProcessingPlan,
	d *biz.Decision, n int,
) ([]byte, error) {
	enc := proto.MarshalOptions{Deterministic: true}
	outputs := p.Outputs
	p.Outputs = nil
	meta, err := enc.Marshal(p)
	if err != nil {
		return nil, biz.ErrEventInvalid
	}
	if len(outputs) == 0 {
		return meta, nil
	}
	tail := meta
	for len(tail) > 0 {
		num, _, size := protowire.ConsumeField(tail)
		if size <= 0 {
			return nil, biz.ErrEventInvalid
		}
		if num > outputsField {
			break
		}
		tail = tail[size:]
	}
	buf := make([]byte, 0, n)
	buf = append(buf, meta[:len(meta)-len(tail)]...)
	for index, out := range outputs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := s.fillOutput(out, &d.Events[index]); err != nil {
			return nil, err
		}
		buf = protowire.AppendTag(buf, outputsField, protowire.BytesType)
		size := proto.Size(out)
		if size <= 0 || size > n-len(buf) {
			return nil, biz.ErrEventInvalid
		}
		buf = protowire.AppendVarint(buf, uint64(size))
		buf, err = enc.MarshalAppend(buf, out)
		if err != nil {
			return nil, biz.ErrEventInvalid
		}
		outputs[index] = nil
	}
	if len(buf)+len(tail) != n {
		return nil, biz.ErrEventInvalid
	}
	return append(buf, tail...), nil
}

func (s *planSession) fillOutput(out *eventv1.ProcessingPlan_Output, e *biz.Event) error {
	ev, err := encodeDeviceEvent(e, mq.Partition(e.DeviceID, s.owner.cfg.Partitions))
	if err != nil || len(ev.Data) != len(out.Body) {
		return biz.ErrEventInvalid
	}
	sum := sha256.Sum256(ev.Data)
	out.Body, out.Digest = ev.Data, sum[:]
	return nil
}

// decodePlan 只让输出正文引用已核验的原字节。其余字段交给 protobuf 处理，
// 避免大计划同时保留整份原文和所有输出正文的第二份副本。
func decodePlan(data []byte) (*eventv1.ProcessingPlan, error) {
	p := new(eventv1.ProcessingPlan)
	err := extractBytes(data, p, outputsField, func(wire []byte) error {
		if len(p.Outputs) == maxOutputs {
			return ingest.ErrCorrupt
		}
		const bodyField = 3
		out := new(eventv1.ProcessingPlan_Output)
		err := extractBytes(wire, out, bodyField, func(b []byte) error {
			if len(b) == 0 || out.Body != nil {
				return ingest.ErrCorrupt
			}
			out.Body = b
			return nil
		})
		if err != nil {
			return err
		}
		p.Outputs = append(p.Outputs, out)
		return nil
	})
	return p, err
}

func extractBytes(data []byte, dst proto.Message, field protowire.Number, take func([]byte) error) error {
	decode := proto.UnmarshalOptions{Merge: true}
	rest := data
	subjects := 0
	for len(rest) > 0 {
		num, typ, n := protowire.ConsumeField(rest)
		if n <= 0 {
			return ingest.ErrCorrupt
		}
		// 在反序列化身份列表前限制元素数，避免大量空子消息放大损坏计划的内存占用。
		if field == outputsField && num == subjectsField {
			subjects++
			if subjects > maxSubjects {
				return ingest.ErrCorrupt
			}
		}
		if num == field {
			if typ != protowire.BytesType || decode.Unmarshal(data[:len(data)-len(rest)], dst) != nil {
				return ingest.ErrCorrupt
			}
			_, _, tag := protowire.ConsumeTag(rest)
			b, size := protowire.ConsumeBytes(rest[tag:n])
			if size < 0 || take(b[:len(b):len(b)]) != nil {
				return ingest.ErrCorrupt
			}
			data = rest[n:]
		}
		rest = rest[n:]
	}
	if decode.Unmarshal(data, dst) != nil {
		return ingest.ErrCorrupt
	}
	return nil
}
