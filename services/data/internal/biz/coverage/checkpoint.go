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
type Sample struct {
	At                 time.Time
	Digest, Leadership [sha256.Size]byte
	Tracks             []Track
	Uplink, Events     []int64
	Retry              int64
}

// Inspector 每次必须发起实时查询，不能用已缓存的信息代替当前流尾。
type Inspector interface {
	Sample(context.Context) (Sample, error)
}

// Validate 防止空向量、负数、超时、时钟回退或残缺采样进入检查点。
func (s *Sample) Validate(partitions int, now time.Time) error {
	if len(s.Uplink) != partitions || len(s.Events) != partitions || len(s.Tracks) != 2*partitions+1 ||
		s.Digest == ([sha256.Size]byte{}) || s.Leadership == ([sha256.Size]byte{}) || s.Retry < 0 || partitions <= 0 ||
		slices.Min(s.Uplink) < 0 || slices.Min(s.Events) < 0 {
		return ErrEvidence
	}
	if s.At.After(now) || now.Sub(s.At) > 2*time.Second {
		return errors.New("取样超时或时钟回退")
	}
	return nil
}

// Prefixes 来自同一事务实时读取的各来源已证连续序号及下游产出界。
type Prefixes struct {
	Uplink, Events     []int64
	Retry, RetryOutput int64
	EventOutput        []int64
}

// Round 保存租约版本及对外监测结果。未获租约的副本不能更新进度。
type Round struct {
	Lease                                      int64
	Blocked                                    bool
	Latest, First                              time.Time
	UplinkMissing, RetryMissing, EventsMissing int64
}
