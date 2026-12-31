package coverage

import (
	"context"
	"crypto/sha256"
	"errors"
	"slices"
	"time"
)

// 连续检查点依次固定原始上行、脚本重试和最终事件的真实上界。
const (
	Uplink = "uplink"
	Retry  = "retry"
	Events = "events"
	Ready  = "ready"
	Gap    = "gap"
)

// ErrIdentity 表示已确证同名来源被重建或数据回退，必须冻结整个代次。
var ErrIdentity = errors.New("接入流身份、拓扑或顺序不可证明")

// Track 保存一次实时核实的物理流及持久消费者的创建身份，不含任何业务载荷。
type Track struct {
	Stream    string
	CreatedAt time.Time
	Digest    [sha256.Size]byte
	Consumers []byte
	Tail      int64
}

// Sample 是同一轮逐流复核通过的 INFO 结果。尾值来自各流首次观测，不要求跨流同时。
// 登记遥测日志之后，Uplink 与 Events 的长度为 2P：后一半依次是各分区原始日志与标准化日志的流尾。
type Sample struct {
	At                 time.Time
	Digest, Leadership [sha256.Size]byte
	Tracks             []Track
	Uplink, Events     []int64
	Retry              int64
	// Processed 是处理器在各原始日志上已完整处理的原始帧序号，未登记遥测日志时为空。
	Processed []int64
}

// Inspector 每次必须发起实时查询，不能用已缓存的信息代替当前流尾。logs 为真时一并核实两级遥测日志。
type Inspector interface {
	Sample(ctx context.Context, logs bool) (Sample, error)
}

// Validate 防止空向量、负数、超时、时钟回退或残缺采样进入检查点。
func (s *Sample) Validate(partitions int, now time.Time) error {
	sources := partitions + len(s.Processed)
	if len(s.Processed) != 0 && len(s.Processed) != partitions ||
		len(s.Uplink) != sources || len(s.Events) != sources || len(s.Tracks) != 2*sources+1 ||
		s.Digest == ([sha256.Size]byte{}) || s.Leadership == ([sha256.Size]byte{}) || s.Retry < 0 || partitions <= 0 ||
		slices.Min(s.Uplink) < 0 || slices.Min(s.Events) < 0 {
		return ErrEvidence
	}
	if err := s.checkProcessed(partitions); err != nil {
		return err
	}
	if s.At.After(now) || now.Sub(s.At) > 2*time.Second {
		return errors.New("取样超时或时钟回退")
	}
	return nil
}

func (s *Sample) checkProcessed(partitions int) error {
	for p, n := range s.Processed {
		if n < 0 {
			return ErrEvidence
		}
		// 位置先于流尾读取，超过流尾说明原始日志已被重建。
		if n > s.Uplink[partitions+p] {
			return ErrIdentity
		}
	}
	return nil
}

// Prefixes 来自同一事务实时读取的各来源已证连续序号及下游产出界。
type Prefixes struct {
	Uplink, Events     []int64
	Retry, RetryOutput int64
	EventOutput        []int64
}

// For 返回与截点来源数相符的前缀。登记遥测日志之前固定的截点只有 P 个分量，
// 那时开关还没有打开，新日志必为空，因此新来源按已满足处理。
func (p Prefixes) For(sources, partitions int) (Prefixes, bool) {
	if sources != len(p.Uplink) && sources != partitions || sources > len(p.Uplink) {
		return Prefixes{}, false
	}
	p.Uplink, p.Events, p.EventOutput = p.Uplink[:sources], p.Events[:sources], p.EventOutput[:sources]
	return p, true
}

// Round 保存租约版本及对外监测结果。未获租约的副本不能更新进度。
type Round struct {
	Lease                                      int64
	Blocked                                    bool
	Latest, First                              time.Time
	UplinkMissing, RetryMissing, EventsMissing int64
}
