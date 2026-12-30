// Package ingest 封装 ADR-0053 的上行来源、处理凭证与 JetStream 条件存储。
// 技术存储不经过业务发布器，不允许消息去重键、自动重试或向跟随者直接读取。
package ingest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"sync"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"google.golang.org/protobuf/proto"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
)

// 技术存储错误不携带任何上行业务内容。
var (
	// ErrClosed 表示原位置已经关闭，不得以当前配置重做判定。
	ErrClosed = errors.New("ingest: 已关闭的上行位置")
	// ErrCorrupt 表示已存的技术记录不能证明完整输出，禁止重选或发布。
	ErrCorrupt = errors.New("ingest: 存储证据不完整或已损坏")
	// ErrConflict 表示预期序号冲突或有并发条件写，必须重读关闭边界再选整批。
	ErrConflict = errors.New("ingest: 条件写冲突")
	// ErrAmbiguous 表示未获得对本次请求的明确非重复确认，不得据此放行。
	ErrAmbiguous = errors.New("ingest: 条件写结果未知")
	// ErrInvalid 表示请求、来源或范围不符合上行协议。
	ErrInvalid = errors.New("ingest: 上行证据参数非法")
)

const (
	formatVersion = 1
	maxPartitions = 1024
	maxConcurrent = 256
)

// Store 为同一受限身份共用的条件存储客户端。连接与处理期限由调用者持有。
// 不缓存已选计划、分区关闭边界或校验结果，激活代切换时必须更换客户端。
type Store struct {
	js                               jetstream.JetStream
	ids                              idgen.Generator
	clock                            clock.Clock
	observe                          IOObserver
	atomicConn                       atomicPublisher
	blocked                          func() bool
	control, verifies, reads, writes permits

	mu      sync.RWMutex
	streams map[string]binding
}

type binding struct {
	epoch     string
	stream    jetstream.Stream
	partition *planPartition
}

// NewStore 基于 processor 专用技术连接或 data-writer 的维护连接创建客户端。
func NewStore(c *mq.Conn) *Store {
	return NewStoreFromJS(c.JetStream())
}

// NewStoreFromJS 供 iotctl 复用管理连接，在停流时初始化或核对关闭边界。
func NewStoreFromJS(js jetstream.JetStream) *Store {
	return &Store{
		js: js, ids: idgen.V7{}, clock: clock.Real(), streams: make(map[string]binding),
		control: make(permits, controlSlots), verifies: make(permits, verifySlots),
		reads: make(permits, readSlots), writes: make(permits, writeSlots),
	}
}

func (s *Store) acquire(ctx context.Context) error {
	return s.control.acquire(ctx)
}

func (s *Store) release() {
	s.control.release()
}

// stream 只缓存已核对版本与安全约束的访问句柄。所有技术读取都经普通 MSG.GET 取已提交记录。
func (s *Store) stream(ctx context.Context, epoch string, want jetstream.StreamConfig) (jetstream.Stream, error) {
	s.mu.RLock()
	b, ok := s.streams[want.Name]
	s.mu.RUnlock()
	if ok {
		if b.epoch != epoch {
			return nil, fmt.Errorf("%w: 同一客户端不能跨代复用", mq.ErrStreamMismatch)
		}
		return b.stream, nil
	}
	if err := s.acquire(ctx); err != nil {
		return nil, err
	}
	defer s.release()
	if err := mq.VerifyStreams(ctx, s.js, want); err != nil {
		return nil, err
	}
	stream, err := s.js.Stream(ctx, want.Name)
	if err != nil {
		return nil, fmt.Errorf("ingest: 绑定技术存储 %s: %w", want.Name, err)
	}
	info := stream.CachedInfo()
	if info.Config.AllowDirect || info.State.Lost != nil || info.State.Consumers != 0 {
		return nil, fmt.Errorf("%w: 技术存储启用直接读取、存在消费者或已遗失消息", mq.ErrStreamMismatch)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if prev, found := s.streams[want.Name]; found {
		if prev.epoch != epoch || !prev.stream.CachedInfo().Created.Equal(info.Created) {
			return nil, fmt.Errorf("%w: 技术存储的绑定已改变", mq.ErrStreamMismatch)
		}
		return prev.stream, nil
	}
	b = binding{epoch: epoch, stream: stream}
	if want.Name != mq.StreamProcGuard {
		b.partition = &planPartition{reads: make(permits, readSlots/2), writes: make(permits, writeSlots/2)}
	}
	s.streams[want.Name] = b
	return stream, nil
}

// Usage 读取指定原分区的计划容量，调用端据此控制新计划的准入。
func (s *Store) Usage(ctx context.Context, p int) (mq.StreamUsage, error) {
	if p < 0 || p >= maxPartitions {
		return mq.StreamUsage{}, ErrInvalid
	}
	if err := s.acquire(ctx); err != nil {
		return mq.StreamUsage{}, err
	}
	defer s.release()
	stream, err := s.js.Stream(ctx, mq.PartitionStreamName(mq.StreamProcPlan, p))
	if err != nil {
		return mq.StreamUsage{}, fmt.Errorf("ingest: 读取计划容量: %w", err)
	}
	info := stream.CachedInfo()
	leader := info.Config.Replicas == 1
	if info.Cluster != nil {
		leader = info.Cluster.Leader != ""
	}
	return mq.StreamUsage{
		Bytes: info.State.Bytes, MaxBytes: uint64(max(info.Config.MaxBytes, 0)), HasLeader: leader,
	}, nil
}

func (s *Store) read(ctx context.Context, stream jetstream.Stream, subject string) (*jetstream.RawStreamMsg, error) {
	name := stream.CachedInfo().Config.Name
	operation := "read"
	if name == mq.StreamProcGuard {
		operation = "guard"
	}
	p, err := s.request(ctx, name, operation)
	if err != nil {
		return nil, err
	}
	defer p.release(1)
	rec, err := stream.GetLastMsgForSubject(ctx, subject)
	if err != nil {
		return nil, fmt.Errorf("ingest: 从主节点读取记录: %w", err)
	}
	if rec.Subject != subject || rec.Sequence == 0 || rec.Sequence > math.MaxInt64 || len(rec.Data) == 0 {
		return nil, fmt.Errorf("%w: 技术记录的键、序号或内容无效", ErrCorrupt)
	}
	if !conditionalRecord(rec, name) {
		return nil, fmt.Errorf("%w: 技术记录的条件写头不符", ErrCorrupt)
	}
	return rec, nil
}

// 只会读回计划头、分片和 guard，三者均比较当前 subject，不能改用其他键。
// 计划记录的预期序号必须是 0。guard 允许初始化以及基于旧序号的更新。
func conditionalRecord(rec *jetstream.RawStreamMsg, stream string) bool {
	h := rec.Header
	if stream == mq.StreamProcGuard {
		wire := nats.Msg{Data: rec.Data, Header: h}
		if wire.Size() > mq.ProcGuardMaxMsgSize {
			return false
		}
	}
	if len(h[jetstream.ExpectedStreamHeader]) != 1 || h.Get(jetstream.ExpectedStreamHeader) != stream ||
		len(h[jetstream.ExpectedLastSubjSeqHeader]) != 1 {
		return false
	}
	if _, hasID := h[mq.HeaderMsgID]; hasID {
		return false
	}
	if _, other := h[jetstream.ExpectedLastSubjSeqSubjHeader]; other {
		return false
	}
	source := h.Get(jetstream.ExpectedLastSubjSeqHeader)
	if source == "0" {
		return true
	}
	n, err := strconv.ParseUint(source, 10, 63)
	return stream == mq.StreamProcGuard && err == nil && n < rec.Sequence && strconv.FormatUint(n, 10) == source
}

// compareWrite 每次只发一次请求。跨 subject 校验必须显式指定实际比较的 guard 键。
func (s *Store) compareWrite(
	ctx context.Context, stream, subject, compare string, seq int64, data []byte,
) (int64, error) {
	if seq < 0 {
		return 0, ErrInvalid
	}
	operation := "write"
	if stream == mq.StreamProcGuard {
		operation = "guard"
		if subject != compare {
			operation = "verify"
		}
	}
	p, err := s.request(ctx, stream, operation)
	if err != nil {
		return 0, err
	}
	defer p.release(1)
	precondition := jetstream.WithExpectLastSequencePerSubject(uint64(seq))
	if compare != subject {
		precondition = jetstream.WithExpectLastSequenceForSubject(uint64(seq), compare)
	}
	if s.blocked != nil && s.blocked() {
		return 0, mq.ErrStreamMismatch
	}
	ack, err := s.js.Publish(ctx, subject, data, jetstream.WithExpectStream(stream), precondition,
		jetstream.WithRetryAttempts(0))
	if err != nil {
		return 0, writeError(err)
	}
	if ack == nil || ack.Stream != stream || ack.Duplicate || ack.Sequence <= uint64(seq) ||
		ack.Sequence > math.MaxInt64 {
		return 0, ErrAmbiguous
	}
	return int64(ack.Sequence), nil
}

func writeError(err error) error {
	if e, ok := errors.AsType[*jetstream.APIError](err); ok &&
		(e.ErrorCode == jetstream.JSErrCodeStreamWrongLastSequence ||
			e.ErrorCode == jetstream.JSErrCodeStreamWrongLastSequenceConstant) {
		return fmt.Errorf("%w: %w", ErrConflict, err)
	}
	return fmt.Errorf("%w: %w", ErrAmbiguous, err)
}

func marshal(msg proto.Message) ([]byte, error) {
	data, err := proto.MarshalOptions{Deterministic: true}.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("ingest: 序列化技术记录: %w", err)
	}
	return data, nil
}

func unmarshal(data []byte, msg proto.Message) error {
	if err := proto.Unmarshal(data, msg); err != nil {
		return fmt.Errorf("%w: 解码技术记录: %w", ErrCorrupt, err)
	}
	if len(msg.ProtoReflect().GetUnknown()) != 0 {
		return fmt.Errorf("%w: 包含未知技术字段", ErrCorrupt)
	}
	// 技术记录只由版本固定的内部写者按确定顺序产生。拒绝有歧义的重复字段或截断整数。
	canonical, err := marshal(msg)
	if err != nil || !bytes.Equal(canonical, data) {
		return fmt.Errorf("%w: 技术记录不是确定性编码", ErrCorrupt)
	}
	return nil
}

func validID(v string) bool {
	id, err := idgen.Parse(v)
	return err == nil && id.Version() == 7 && id[8]>>6 == 2 && id.String() == v
}
