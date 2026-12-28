package ingest

import (
	"context"
	"fmt"
	"math"
	"strconv"

	"github.com/nats-io/nats.go/jetstream"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
)

// Guard 表示一个分区已获关闭证明的连续上界。除初始化外只能用已核验或已登记的完整值。
// GuardSeq 是 PROC_GUARD 流序号，与 UPLINK 的 RetiredThrough 属于不同序列。
type Guard struct {
	Epoch          string `json:"source_epoch"`
	Partition      int    `json:"partition"`
	BlockSize      int64  `json:"block_size"`
	RetiredThrough int64  `json:"retired_through"`
	GuardSeq       int64  `json:"guard_seq"`
}

func (g Guard) valid() bool {
	return validID(g.Epoch) && g.Partition >= 0 && g.Partition < maxPartitions &&
		g.BlockSize > 0 && g.RetiredThrough >= 0 && g.GuardSeq > 0
}

func prefix(epoch string, p int) (string, error) {
	id, err := idgen.Parse(epoch)
	if err != nil || !validID(epoch) || p < 0 || p >= maxPartitions {
		return "", ErrInvalid
	}
	return idgen.Compact(id) + "." + strconv.Itoa(p), nil
}

// GuardSubject 构造指定激活代与原分区的唯一关闭边界键，不接收外部 subject。
func GuardSubject(epoch string, p int) (string, error) {
	key, err := prefix(epoch, p)
	if err != nil {
		return "", err
	}
	return "ingest.control." + key + ".guard", nil
}

func (s *Store) guardStream(ctx context.Context, epoch string) (jetstream.Stream, error) {
	id, err := idgen.Parse(epoch)
	if err != nil || !validID(epoch) {
		return nil, ErrInvalid
	}
	return s.stream(ctx, epoch, mq.ProcGuardStream(id, mq.StreamOptions{}))
}

func (s *Store) planStream(ctx context.Context, g Guard) (jetstream.Stream, error) {
	id, err := idgen.Parse(g.Epoch)
	if err != nil || !g.valid() {
		return nil, ErrInvalid
	}
	return s.stream(ctx, g.Epoch, mq.ProcPlanStream(id, g.Partition, mq.StreamOptions{}))
}

// InitGuard 在已批准的空代中以预期序号 0 初始化一个分区，返回真实的已确认序号。
// 已有记录、确认不明或流绑定不一致时返回错误，不自动覆盖。
func (s *Store) InitGuard(ctx context.Context, g Guard) (Guard, error) {
	if g.GuardSeq != 0 {
		return Guard{}, ErrInvalid
	}
	return s.writeGuard(ctx, g)
}

// AdvanceGuard 只允许使用已提交关闭意图的原条件向前推进。无确认时保留 PG 意图，禁止直接清理。
func (s *Store) AdvanceGuard(ctx context.Context, g Guard, through int64) (Guard, error) {
	if !g.valid() || through <= g.RetiredThrough {
		return Guard{}, ErrInvalid
	}
	g.RetiredThrough = through
	return s.writeGuard(ctx, g)
}

func (s *Store) writeGuard(ctx context.Context, g Guard) (Guard, error) {
	subject, err := GuardSubject(g.Epoch, g.Partition)
	if err != nil || g.BlockSize <= 0 || g.RetiredThrough < 0 || g.Partition < 0 || g.Partition >= maxPartitions {
		return Guard{}, ErrInvalid
	}
	if _, err = s.guardStream(ctx, g.Epoch); err != nil {
		return Guard{}, err
	}
	data, err := marshal(&eventv1.IngestGuard{
		FormatVersion: formatVersion, SourceEpoch: g.Epoch, SourcePartition: new(int32(g.Partition)),
		BlockSize: g.BlockSize, RetiredThrough: g.RetiredThrough,
	})
	if err != nil {
		return Guard{}, err
	}
	g.GuardSeq, err = s.compareWrite(ctx, mq.StreamProcGuard, subject, subject, g.GuardSeq, data)
	if err != nil {
		return Guard{}, fmt.Errorf("ingest: 提交关闭边界: %w", err)
	}
	return g, nil
}

// ReadGuard 从主节点读取当前关闭边界，缺失不能按初始值解释。
func (s *Store) ReadGuard(ctx context.Context, epoch string, p int) (Guard, error) {
	subject, err := GuardSubject(epoch, p)
	if err != nil {
		return Guard{}, err
	}
	stream, err := s.guardStream(ctx, epoch)
	if err != nil {
		return Guard{}, err
	}
	rec, err := s.read(ctx, stream, subject)
	if err != nil {
		return Guard{}, fmt.Errorf("ingest: 读取关闭边界: %w", err)
	}
	var msg eventv1.IngestGuard
	if err := unmarshal(rec.Data, &msg); err != nil {
		return Guard{}, err
	}
	if msg.GetFormatVersion() != formatVersion || msg.GetSourceEpoch() != epoch || msg.SourcePartition == nil ||
		int(msg.GetSourcePartition()) != p || msg.GetBlockSize() <= 0 || msg.GetRetiredThrough() < 0 ||
		rec.Sequence > math.MaxInt64 {
		return Guard{}, fmt.Errorf("%w: 分区关闭边界字段不匹配", ErrCorrupt)
	}
	return Guard{
		Epoch: epoch, Partition: p, BlockSize: msg.GetBlockSize(),
		RetiredThrough: msg.GetRetiredThrough(), GuardSeq: int64(rec.Sequence),
	}, nil
}
