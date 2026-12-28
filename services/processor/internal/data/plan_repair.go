package data

import (
	"context"
	"errors"
	"math"
	"sync"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/processor/internal/biz"
)

var errPartitionPaused = errors.New("processor: 暂停本分区计划准入")

// deliveredThrough 只用于限定补全候选，不作为 U 连续覆盖或 ACK 的证据。
func deliveredThrough(ctx context.Context, js jetstream.JetStream, stream string) (int64, error) {
	c, err := js.Consumer(ctx, stream, biz.UplinkDurable)
	if err != nil {
		return 0, err
	}
	info := c.CachedInfo()
	if info.Stream != stream || info.Name != biz.UplinkDurable || info.Delivered.Stream > math.MaxInt64 ||
		info.Config.MaxAckPending != biz.UplinkPending || info.NumAckPending < 1 {
		return 0, mq.ErrStreamMismatch
	}
	return int64(info.Delivered.Stream), nil
}

// repairWindow 在第一次停新计划时冻结该分区已由服务端交给处理器的最大位置。
// 已有凭证的前缀可能领先 guard，故不能以 retired_through+1 猜测第一个缺位。
// 保留队列不改变服务端投递计数，本机单独记下受阻的原项，条数不超过 durable 在途上限。
type repairWindow struct {
	mu      sync.Mutex
	through int64
	held    map[int64]struct{}
}

func (w *repairWindow) reset() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.through, w.held = 0, nil
}

func (w *repairWindow) eligible(ctx context.Context, s *planSession) (bool, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	n := s.env.Delivery.Sequence
	if w.through == 0 {
		through, err := s.owner.delivered(ctx, s.guard.Partition)
		if err != nil || through < n {
			return false, err
		}
		w.through, w.held = through, make(map[int64]struct{})
	}
	if n > w.through {
		return false, nil
	}
	if _, held := w.held[n]; held || s.env.NumDelivered > 1 {
		delete(w.held, n)
		return true, nil
	}
	if len(w.held) < biz.UplinkPending {
		w.held[n] = struct{}{}
	}
	return false, nil
}

func (s *planSession) reservePlan(ctx context.Context, phase string, size int) (func(), error) {
	p := s.guard.Partition
	part := &s.owner.parts[p]
	if phase != phaseIngress {
		return part.space.reserve(size, true)
	}
	done, err := part.space.reserve(size, false)
	if err == nil {
		part.repair.reset()
		return done, nil
	}
	if errors.Is(err, errPlanStopped) {
		ok, checkErr := part.repair.eligible(ctx, s)
		if checkErr != nil {
			err = checkErr
		} else if ok {
			// 补全仍须遵守分区剩余物理字节与所有在途预留。
			done, err = part.space.reserve(size, true)
			if err == nil {
				return done, nil
			}
		}
	}
	s.owner.budget.gates[p].Set("plan_pressure", true)
	return nil, errors.Join(errPartitionPaused, err)
}
