package dlq

import (
	"context"
	"errors"
	"math"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/ingest"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/dlq"
	"github.com/linxin2429/Starling/services/data/internal/data/pg"
)

// ReplayGuard 将可读边界、开放计划存在性校验和发布前的原子保护组合在同一处。
type ReplayGuard struct {
	pg.Evidence
	Conn *mq.Conn
}

// CheckReplay 核实主库绑定的物理流和入口决定。不授予 API 对计划正文的读权限。
func (g ReplayGuard) CheckReplay(ctx context.Context, o coverage.ReplayOrigin) (coverage.ReplaySlot, error) {
	var slot coverage.ReplaySlot
	b, err := g.ReplayBoundary(ctx, o)
	if err != nil {
		return slot, err
	}
	if o.RequirePlan {
		if err := g.checkPlan(ctx, o, b); err != nil {
			return slot, err
		}
	}
	target, err := g.Conn.JetStream().Stream(ctx, o.Stream)
	if err != nil {
		return slot, biz.ErrUnavailable.WithCause(err)
	}
	info := target.CachedInfo()
	if !info.Created.Truncate(time.Microsecond).Equal(b.StreamCreatedAt) ||
		info.State.Lost != nil || info.State.LastSeq >= math.MaxInt64 || int64(info.State.LastSeq) < o.Isolated {
		return slot, biz.ErrDLQMessageNotReplayable
	}
	return coverage.ReplaySlot{Origin: o, Target: int64(info.State.LastSeq) + 1}, nil
}

func (g ReplayGuard) checkPlan(ctx context.Context, o coverage.ReplayOrigin, b coverage.ReplayBoundary) error {
	guard := ingest.Guard{
		Epoch: o.Epoch.String(), Partition: o.Partition, BlockSize: b.BlockSize,
		RetiredThrough: b.RetiredThrough, GuardSeq: b.GuardSeq,
	}
	head, err := ingest.IngressHeadSubject(guard, o.Sequence)
	if err != nil {
		return biz.ErrDLQMessageNotReplayable
	}
	js := g.Conn.JetStream()
	config := mq.ProcPlanStream(o.Epoch, o.Partition, mq.StreamOptions{})
	if err := mq.VerifyStreams(ctx, js, config); err != nil {
		return biz.ErrUnavailable.WithCause(err)
	}
	plans, err := js.Stream(ctx, config.Name)
	if err != nil {
		return biz.ErrUnavailable.WithCause(err)
	}
	info, err := plans.Info(ctx, jetstream.WithSubjectFilter(head))
	if err != nil {
		return biz.ErrUnavailable.WithCause(err)
	}
	if !info.Created.Truncate(time.Microsecond).Equal(b.PlanCreatedAt) || info.State.Lost != nil ||
		info.State.Consumers != 0 || len(info.State.Subjects) != 1 || info.State.Subjects[head] != 1 {
		return biz.ErrDLQMessageNotReplayable
	}
	return nil
}

type preparedReplay struct {
	*nats.Msg
	witness *coverage.ReplayWitness
	slot    coverage.ReplaySlot
}

func (s *stream) attempt(ctx context.Context, p *preparedReplay) (bool, bool, error) {
	if p.slot.Target == 0 {
		ack, err := s.pub.PublishMsg(ctx, p.Msg)
		if err := validAck(p.Msg, ack, err); err != nil {
			return ack.Duplicate, false, err
		}
		return ack.Duplicate, false, s.recordReplay(ctx, p, ack)
	}
	// 先持久化唯一可能新增的位置，再携预期流尾发送。旧调用迟到也不能写入随后的任一位置。
	key, err := s.rules.Fence.ReserveReplay(ctx, p.slot)
	if err != nil {
		return false, false, err
	}
	p.Header.Set(jetstream.ExpectedLastSeqHeader, strconv.FormatInt(p.slot.Target-1, 10))
	ack, err := s.pub.PublishMsg(ctx, p.Msg)
	return s.completeReplay(ctx, p, key, ack, err)
}

func validAck(pub *nats.Msg, ack mq.PubAck, err error) error {
	if errors.Is(err, nats.ErrTimeout) {
		return biz.ErrTimeout.WithCause(err)
	}
	expected := pub.Header.Get(jetstream.ExpectedStreamHeader)
	if err == nil && (ack.Sequence == 0 || (expected != "" && ack.Stream != expected)) {
		return biz.ErrUnavailable
	}
	return err
}

func (s *stream) completeReplay(ctx context.Context, p *preparedReplay, id uuid.UUID,
	ack mq.PubAck, err error,
) (bool, bool, error) {
	if e, ok := errors.AsType[*jetstream.APIError](err); ok &&
		(e.ErrorCode == jetstream.JSErrCodeStreamWrongLastSequence ||
			e.ErrorCode == jetstream.JSErrCodeStreamWrongLastSequenceConstant) {
		// 流尾竞争失败，没有占用新位置。下一次必须重新核对开放位置和申请独立保护。
		return false, true, s.rules.Fence.WithdrawReplay(ctx, id)
	}
	if err := validAck(p.Msg, ack, err); err != nil {
		return false, false, err
	}
	if ack.Sequence > math.MaxInt64 || int64(ack.Sequence) != p.slot.Target {
		if ack.Duplicate {
			// 去重应答可能指向更早已确认的消息。只撤本次未写入的位置，不接触其他尝试。
			return true, false, s.rules.Fence.WithdrawReplay(ctx, id)
		}
		return false, false, biz.ErrUnavailable
	}
	// 同一目标也可能被另一尝试写入。无论 Duplicate 位如何，都需其真实新物理位置连续证明。
	return ack.Duplicate, false, s.recordReplay(ctx, p, ack)
}

func (s *stream) Publish(ctx context.Context, m *dlq.Message, n int32) (bool, error) {
	for range 3 {
		pub, err := s.prepare(ctx, m, n)
		if err != nil {
			return false, err
		}
		duplicate, retry, err := s.attempt(ctx, pub)
		if err != nil || !retry {
			return duplicate, err
		}
	}
	return false, biz.ErrUnavailable
}
