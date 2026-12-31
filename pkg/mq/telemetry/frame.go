// Package telemetry 实现常规遥测的攒帧日志：帧编解码、按末尾序号写入、按位置读取、读者归属与裁剪。
// 设计见 docs/design/telemetry-log.md，协议模型见 docs/design/tla/telemetry-log。
package telemetry

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"

	"github.com/google/uuid"
	"github.com/klauspost/compress/zstd"
	"github.com/nats-io/nats.go"
	"google.golang.org/protobuf/proto"

	"buf.build/go/protovalidate"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/mq"
)

// 帧的长度上限。压缩后的上限低于 NATS 默认的 1 MB max_payload，给消息头留出余量。
const (
	// MaxEntries 是一个原始帧的上报数上限。
	MaxEntries = 256
	// MaxUplinkSize 是原始帧压缩前的长度上限。即使完全不可压缩也低于 max_payload。
	MaxUplinkSize = 768 << 10
	// MaxFrameSize 是任何帧压缩后的长度上限。
	MaxFrameSize = 900 << 10
	// MaxInflated 是解压后的长度上限，超出按坏帧处理。
	MaxInflated = 4 << 20
	// MaxOutcomes 是标准化帧对应的上报数上限。
	MaxOutcomes = 1024
)

const (
	// HeaderCodec 说明消息体的压缩方式。
	HeaderCodec = "Iot-Codec"
	// HeaderSize 是压缩前的长度，解压前先核对，不能据压缩内容分配内存。
	HeaderSize = "Iot-Size"
	// HeaderThrough 是标准化帧的来源终点，供运维核对，不必解压。
	HeaderThrough = "Iot-Through"

	codecZstd = "zstd"
)

var (
	// ErrCorrupt 表示帧无法解压、解码或不满足契约。
	ErrCorrupt = errors.New("telemetry: 帧内容损坏")
	// ErrTooLarge 表示帧超过长度上限，写入方须拆分。
	ErrTooLarge = errors.New("telemetry: 帧超过长度上限")
	// ErrInvalid 表示待写入的帧不满足契约。写入后读者会把它当作坏帧，处理器也无法再从末帧恢复。
	ErrInvalid = errors.New("telemetry: 帧不满足契约")
)

// Source 是原始日志中的位置：原始帧序号、帧内下标，以及该条是否为帧内最后一条。
type Source struct {
	Sequence int64
	Index    int32
	Last     bool
}

// Complete 返回最后一个完整处理的原始帧。只处理了一部分的帧不能裁剪，也不算越过截点。
func (s Source) Complete() int64 {
	if s.Last || s.Sequence == 0 {
		return s.Sequence
	}
	return s.Sequence - 1
}

// Before 判断 s 是否在 o 之前。
func (s Source) Before(o Source) bool {
	return s.Sequence < o.Sequence || s.Sequence == o.Sequence && s.Index < o.Index
}

func (s Source) proto() *eventv1.TelemetrySource {
	return &eventv1.TelemetrySource{Sequence: s.Sequence, Index: s.Index, Last: s.Last}
}

// SourceOf 转换契约中的位置。
func SourceOf(p *eventv1.TelemetrySource) Source {
	return Source{Sequence: p.GetSequence(), Index: p.GetIndex(), Last: p.GetLast()}
}

func (s Source) valid() bool {
	return s.Sequence >= 0 && s.Index >= 0 && s.Index < MaxEntries && (s.Sequence > 0 || s == Source{})
}

func (s Source) String() string {
	last := "0"
	if s.Last {
		last = "1"
	}
	return strconv.FormatInt(s.Sequence, 10) + "." + strconv.Itoa(int(s.Index)) + "." + last
}

// ParseSource 解析 HeaderThrough 的取值，只接受规范形式。
func ParseSource(raw string) (Source, error) {
	var s Source
	fields := strings.Split(raw, ".")
	if len(fields) != 3 {
		return s, ErrCorrupt
	}
	seq, err := strconv.ParseInt(fields[0], 10, 64)
	if err != nil {
		return s, ErrCorrupt
	}
	index, err := strconv.ParseInt(fields[1], 10, 32)
	if err != nil {
		return s, ErrCorrupt
	}
	s = Source{Sequence: seq, Index: int32(index), Last: fields[2] == "1"}
	if !s.valid() || s.String() != raw {
		return Source{}, ErrCorrupt
	}
	return s, nil
}

// codec 的编码器与解码器可以并发使用 EncodeAll 和 DecodeAll，进程内共用一份。
var codec = sync.OnceValues(func() (*codecPair, error) {
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest))
	if err != nil {
		return nil, fmt.Errorf("telemetry: 创建压缩器: %w", err)
	}
	dec, err := zstd.NewReader(nil, zstd.WithDecoderMaxMemory(MaxInflated), zstd.WithDecoderConcurrency(0))
	if err != nil {
		return nil, fmt.Errorf("telemetry: 创建解压器: %w", err)
	}
	return &codecPair{enc: enc, dec: dec}, nil
})

type codecPair struct {
	enc *zstd.Encoder
	dec *zstd.Decoder
}

// seal 压缩消息体并写入长度头。压缩后超过上限返回 ErrTooLarge。
func seal(raw []byte, h nats.Header) ([]byte, error) {
	if len(raw) > MaxInflated {
		return nil, ErrTooLarge
	}
	c, err := codec()
	if err != nil {
		return nil, err
	}
	out := c.enc.EncodeAll(raw, make([]byte, 0, len(raw)/2))
	if len(out) > MaxFrameSize {
		return nil, ErrTooLarge
	}
	h[HeaderCodec] = []string{codecZstd}
	h[HeaderSize] = []string{strconv.Itoa(len(raw))}
	return out, nil
}

// open 按头部声明的长度解压。声明与实际不符、超长或截断都按损坏处理。
func open(h nats.Header, data []byte) ([]byte, error) {
	if len(h[HeaderCodec]) != 1 || h[HeaderCodec][0] != codecZstd || len(h[HeaderSize]) != 1 {
		return nil, fmt.Errorf("%w: 缺少编码说明", ErrCorrupt)
	}
	size, err := strconv.Atoi(h[HeaderSize][0])
	if err != nil || size <= 0 || size > MaxInflated || strconv.Itoa(size) != h[HeaderSize][0] {
		return nil, fmt.Errorf("%w: 声明长度非法", ErrCorrupt)
	}
	c, err := codec()
	if err != nil {
		return nil, err
	}
	out, err := c.dec.DecodeAll(data, make([]byte, 0, size))
	if err != nil {
		return nil, fmt.Errorf("%w: 解压: %w", ErrCorrupt, err)
	}
	if len(out) != size {
		return nil, fmt.Errorf("%w: 实际长度与声明不符", ErrCorrupt)
	}
	return out, nil
}

func decode(m *mq.Message, ceType string, into proto.Message) error {
	if len(m.Header[mq.HeaderType]) != 1 || m.Type() != ceType {
		return fmt.Errorf("%w: 事件类型不符", ErrCorrupt)
	}
	raw, err := open(m.Header, m.Data)
	if err != nil {
		return err
	}
	if err := proto.Unmarshal(raw, into); err != nil {
		return fmt.Errorf("%w: 解码: %w", ErrCorrupt, err)
	}
	if err := protovalidate.Validate(into); err != nil {
		// 校验错误可能带有报文取值，只保留类别。
		return fmt.Errorf("%w: 不满足契约", ErrCorrupt)
	}
	return nil
}

func build(ctx context.Context, b *mq.Builder, ev *mq.Event, body proto.Message) (*nats.Msg, error) {
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(body)
	if err != nil {
		return nil, fmt.Errorf("%w: 编码: %w", ErrInvalid, err)
	}
	h := make(nats.Header, 12)
	for k, v := range ev.Header {
		h[k] = v
	}
	if ev.Data, err = seal(raw, h); err != nil {
		return nil, err
	}
	ev.Header = h
	msg, err := b.Build(ctx, ev)
	if err != nil {
		return nil, fmt.Errorf("telemetry: 构造帧: %w", err)
	}
	return msg, nil
}

// BuildUplink 构造一帧上行。id 同时用作 ce-id 与 Nats-Msg-Id，重试时必须原样重发返回的消息。
func BuildUplink(
	ctx context.Context, b *mq.Builder, id uuid.UUID, partition int, entries []*eventv1.UplinkFrameEntry,
) (*nats.Msg, error) {
	if len(entries) == 0 || len(entries) > MaxEntries {
		return nil, ErrTooLarge
	}
	return build(ctx, b, &mq.Event{
		ID: id, Subject: mq.TelemetryRawSubject(partition), Type: mq.CETypeUplinkFramed,
	}, &eventv1.UplinkFrame{Entries: entries})
}

// DecodeUplink 解码一帧上行。信封由调用方逐条解码，单条损坏不影响其他上报。
func DecodeUplink(m *mq.Message) (*eventv1.UplinkFrame, error) {
	f := new(eventv1.UplinkFrame)
	if err := decode(m, mq.CETypeUplinkFramed, f); err != nil {
		return nil, err
	}
	return f, nil
}

// Contiguous 核对本帧是否紧接 prev 之后。空帧的终点与起点相同。
func Contiguous(prev Source, f *eventv1.TelemetryFrame) bool {
	start, through := SourceOf(f.GetStart()), SourceOf(f.GetThrough())
	return start == prev && start.valid() && through.valid() && (start == through || start.Before(through))
}

// DecodeFrame 解码并核对一帧标准化结果。
func DecodeFrame(m *mq.Message) (*eventv1.TelemetryFrame, error) {
	f := new(eventv1.TelemetryFrame)
	if err := decode(m, mq.CETypeTelemetryFramed, f); err != nil {
		return nil, err
	}
	if !Contiguous(SourceOf(f.GetStart()), f) || len(f.GetOutcomes()) > MaxOutcomes {
		return nil, fmt.Errorf("%w: 来源区间非法", ErrCorrupt)
	}
	return f, nil
}
