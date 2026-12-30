package ingest

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/nats-io/nats.go/jetstream"
	"golang.org/x/sync/errgroup"
	"google.golang.org/protobuf/encoding/protowire"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/mq"
)

const (
	partSize        = 512 << 10
	maxPlanSize     = 512 << 20
	partConcurrency = 8
)

// Plan 是按原位置及阶段选中的完整结果。Data 为不可变的确定性 protobuf 原字节，
// 不得重编码或修改。只有在 Verify 明确成功后才可从同一个内存副本发布。
type Plan struct {
	Sequence int64
	Phase    string
	Data     []byte
	Digest   [sha256.Size]byte

	key      planKey
	selected [sha256.Size]byte
}

type planKey struct {
	guard  Guard
	seq    int64
	phase  string
	base   string
	stream string
}

func locate(g Guard, seq int64, phase string) (planKey, error) {
	head, err := blockPrefix(g, seq)
	if err != nil {
		return planKey{}, err
	}
	if seq <= g.RetiredThrough {
		return planKey{}, ErrClosed
	}
	if phase != "ingress" && phase != "decode" && phase != "reply" {
		return planKey{}, ErrInvalid
	}
	return planKey{
		guard: g, seq: seq, phase: phase, base: head + strconv.FormatInt(seq, 10) + "." + phase,
		stream: mq.PartitionStreamName(mq.StreamProcPlan, g.Partition),
	}, nil
}

func (k planKey) selectedPlan(data []byte, sum [sha256.Size]byte) Plan {
	return Plan{Sequence: k.seq, Phase: k.phase, Data: data, Digest: sum, key: k, selected: sum}
}

func (k planKey) part(attempt string, i int) string {
	// 创建和回读均已先校验 UUIDv7，所有片都用已核实的同一个尝试标识。
	return k.base + ".part." + strings.ReplaceAll(attempt, "-", "") + "." + strconv.Itoa(i)
}

// Lookup 在执行脚本或重新选用配置前查找已选结果。仅无已提交的头时返回 ok=false、err=nil。
// 可选 reserve 在读回已选头并核对总长度之后、分配拼接缓冲区之前调用，预算由调用者持有至用完原字节。
func (s *Store) Lookup(
	ctx context.Context, g Guard, seq int64, phase string, reserve ...func(size int) error,
) (Plan, bool, error) {
	if len(reserve) > 1 {
		return Plan{}, false, ErrInvalid
	}
	k, err := locate(g, seq, phase)
	if err != nil {
		return Plan{}, false, err
	}
	stream, err := s.planStream(ctx, g)
	if err != nil {
		return Plan{}, false, err
	}
	return s.lookup(ctx, stream, k, reserve)
}

func (s *Store) lookup(
	ctx context.Context, stream jetstream.Stream, k planKey, reserve []func(int) error,
) (Plan, bool, error) {
	rec, err := s.read(ctx, stream, k.base+".head")
	if errors.Is(err, jetstream.ErrMsgNotFound) {
		return Plan{}, false, nil
	}
	if err != nil {
		return Plan{}, false, err
	}
	var head eventv1.IngestPlanHead
	if err := decodeHead(rec.Data, &head); err != nil {
		return Plan{}, false, err
	}
	if err := k.checkHead(&head); err != nil {
		return Plan{}, false, err
	}
	if len(reserve) == 1 && reserve[0] != nil {
		if err := reserve[0](int(head.GetSizeBytes())); err != nil {
			return Plan{}, false, fmt.Errorf("ingest: 预留已选结果空间: %w", err)
		}
	}
	data := head.GetInlineData()
	if len(data) == 0 {
		data, err = s.readParts(ctx, stream, k, &head)
		if err != nil {
			return Plan{}, false, err
		}
	}
	sum := sha256.Sum256(data)
	if !bytes.Equal(sum[:], head.GetDigest()) {
		return Plan{}, false, fmt.Errorf("%w: 结果摘要不匹配", ErrCorrupt)
	}
	return k.selectedPlan(data, sum), true, nil
}

// 内联内容是确定性头的最后一项。直接引用这段不可变的原字节，避免预留预算前就解码、
// 再编码一份最多 512 KiB 的结果。分片头只核对清单，拼接空间由调用者另行预留。
func decodeHead(data []byte, h *eventv1.IngestPlanHead) error {
	// v1 元数据包含两个 UUID、位置、阶段和整体摘要。外部清单至多 1024 个 32 字节摘要。
	const (
		inlineField   = 9
		metadataLimit = 512
		maxDigestList = (maxPlanSize / partSize) * (sha256.Size + 2)
	)
	if len(data) > partSize+metadataLimit {
		return ErrCorrupt
	}
	for remaining := data; len(remaining) > 0; {
		num, typ, size := protowire.ConsumeField(remaining)
		if size <= 0 {
			return ErrCorrupt
		}
		if num == inlineField {
			if typ != protowire.BytesType || size != len(remaining) || len(data)-size > metadataLimit ||
				uint64(remaining[0]) != protowire.EncodeTag(inlineField, protowire.BytesType) {
				return ErrCorrupt
			}
			return decodeInline(data[:len(data)-size], remaining[1:], h)
		}
		remaining = remaining[size:]
	}
	if len(data) > metadataLimit+maxDigestList {
		return ErrCorrupt
	}
	return unmarshal(data, h)
}

func decodeInline(metadata, value []byte, h *eventv1.IngestPlanHead) error {
	body, n := protowire.ConsumeBytes(value)
	if len(body) == 0 || len(body) > partSize || n != protowire.SizeBytes(len(body)) {
		return ErrCorrupt
	}
	if err := unmarshal(metadata, h); err != nil {
		return err
	}
	if len(h.GetPartDigests()) != 0 {
		return fmt.Errorf("%w: 内联头不能携带分片清单", ErrCorrupt)
	}
	h.InlineData = body[:len(body):len(body)]
	return nil
}

func (k planKey) checkHead(h *eventv1.IngestPlanHead) error {
	if h.GetFormatVersion() != formatVersion || h.GetSourceEpoch() != k.guard.Epoch || h.SourcePartition == nil ||
		int(h.GetSourcePartition()) != k.guard.Partition || h.GetSourceSeq() != k.seq || h.GetPhase() != k.phase ||
		!validID(h.GetAttemptId()) || len(h.GetDigest()) != sha256.Size {
		return fmt.Errorf("%w: 已选头的身份或版本不匹配", ErrCorrupt)
	}
	return checkSize(h)
}

func checkSize(h *eventv1.IngestPlanHead) error {
	n := h.GetSizeBytes()
	if n <= 0 || n > maxPlanSize {
		return fmt.Errorf("%w: 已选长度越界", ErrCorrupt)
	}
	parts := h.GetPartDigests()
	if n <= partSize {
		if int64(len(h.GetInlineData())) != n || len(parts) != 0 {
			return fmt.Errorf("%w: 内联头不完整", ErrCorrupt)
		}
		return nil
	}
	if len(h.GetInlineData()) != 0 || int64(len(parts)) != (n+partSize-1)/partSize {
		return fmt.Errorf("%w: 分片清单长度错误", ErrCorrupt)
	}
	for _, digest := range parts {
		if len(digest) != sha256.Size {
			return fmt.Errorf("%w: 分片摘要格式错误", ErrCorrupt)
		}
	}
	return nil
}

func (s *Store) readParts(
	ctx context.Context, stream jetstream.Stream, k planKey, h *eventv1.IngestPlanHead,
) ([]byte, error) {
	data := make([]byte, int(h.GetSizeBytes()))
	group, work := errgroup.WithContext(ctx)
	group.SetLimit(partConcurrency)
	for i, want := range h.GetPartDigests() {
		if work.Err() != nil {
			break
		}
		group.Go(func() error {
			rec, err := s.read(work, stream, k.part(h.GetAttemptId(), i))
			if err != nil {
				return fmt.Errorf("ingest: 读取已选片 %d: %w", i, err)
			}
			sum := sha256.Sum256(rec.Data)
			begin := i * partSize
			dst := data[begin:min(begin+partSize, len(data))]
			if len(rec.Data) != len(dst) || !bytes.Equal(want, sum[:]) {
				return fmt.Errorf("%w: 已选片 %d 的长度或摘要不符", ErrCorrupt, i)
			}
			copy(dst, rec.Data)
			return nil
		})
	}
	if err := group.Wait(); errors.Is(err, jetstream.ErrMsgNotFound) {
		// 读到头以后，维护者仍可能先关闭再清理。已关闭的位置交给持新边界的工作者处理，
		// 只有边界仍开放却丢失已承诺分片时，才需要按存储损坏封存。
		now, guardErr := s.ReadGuard(ctx, k.guard.Epoch, k.guard.Partition)
		if guardErr != nil {
			return nil, guardErr
		}
		if k.seq <= now.RetiredThrough {
			return nil, ErrConflict
		}
		return nil, fmt.Errorf("%w: %w", ErrCorrupt, err)
	} else if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return data, nil
}

// Select 尝试按阶段创建不可变结果。只有同一次请求明确获得非重复确认时才能使用本地候选，
// 其他情况一律读取已提交的头和该头的片段。reserve 只对读回的结果生效，接口同 Lookup。
func (s *Store) Select(
	ctx context.Context, g Guard, seq int64, phase string, data []byte, reserve ...func(size int) error,
) (Plan, error) {
	if len(data) == 0 || len(data) > maxPlanSize || len(reserve) > 1 {
		return Plan{}, ErrInvalid
	}
	k, err := locate(g, seq, phase)
	if err != nil {
		return Plan{}, err
	}
	stream, err := s.planStream(ctx, g)
	if err != nil {
		return Plan{}, err
	}
	candidate := k.selectedPlan(data, sha256.Sum256(data))
	writeErr := s.create(ctx, stream, &candidate)
	if writeErr == nil {
		return candidate, nil
	}
	plan, ok, err := s.lookup(ctx, stream, k, reserve)
	if err != nil {
		return Plan{}, errors.Join(writeErr, err)
	}
	if !ok {
		return Plan{}, writeErr
	}
	return plan, nil
}

func (s *Store) create(ctx context.Context, stream jetstream.Stream, plan *Plan) error {
	k := plan.key
	p := k.guard.Partition
	id := s.ids.New().String()
	if p < 0 || p >= maxPartitions || !validID(id) {
		return ErrInvalid
	}
	head := eventv1.IngestPlanHead{
		FormatVersion: formatVersion, SourceEpoch: k.guard.Epoch, SourcePartition: new(int32(p)),
		SourceSeq: k.seq, Phase: k.phase, AttemptId: id, SizeBytes: int64(len(plan.Data)), Digest: plan.Digest[:],
	}
	if len(plan.Data) <= partSize {
		head.InlineData = plan.Data
	} else {
		parts, err := s.storeParts(ctx, stream, k, id, plan.Data)
		if err != nil {
			return err
		}
		head.PartDigests = parts
	}
	body, err := marshal(&head)
	if err != nil {
		return err
	}
	h := inlineHead{seq: k.seq, subject: k.base + ".head", body: body}
	if s.atomicConn != nil && k.phase == "ingress" && len(plan.Data) <= partSize &&
		stream.CachedInfo().Config.AllowAtomicPublish {
		return s.writeHead(ctx, k, h)
	}
	return s.singleHead(ctx, k.stream, h)
}

func (s *Store) singleHead(ctx context.Context, stream string, h inlineHead) error {
	seq, err := s.compareWrite(ctx, stream, h.subject, h.subject, 0, h.body)
	if err == nil && seq > 0 {
		s.partition(stream).progress.committed(uint64(seq), uint64(seq), h.seq)
	}
	return err
}

func (s *Store) storeParts(
	ctx context.Context, stream jetstream.Stream, k planKey, attempt string, data []byte,
) ([][]byte, error) {
	parts := make([][]byte, (len(data)+partSize-1)/partSize)
	group, work := errgroup.WithContext(ctx)
	group.SetLimit(partConcurrency)
	for i := range parts {
		if work.Err() != nil {
			break
		}
		group.Go(func() error {
			fragment := data[i*partSize : min((i+1)*partSize, len(data))]
			sum := sha256.Sum256(fragment)
			parts[i] = sum[:]
			key := k.part(attempt, i)
			seq, err := s.compareWrite(work, k.stream, key, key, 0, fragment)
			if err == nil && seq > 0 {
				s.partition(k.stream).progress.committed(uint64(seq), uint64(seq), 0)
				return nil
			}
			// 未决的片段只有在主节点按精确键读回原字节后才能被引用。
			got, readErr := s.read(work, stream, key)
			if readErr != nil {
				return errors.Join(err, readErr)
			}
			if !bytes.Equal(fragment, got.Data) {
				return fmt.Errorf("%w: 同一尝试写入不同分片", ErrCorrupt)
			}
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return parts, nil
}
