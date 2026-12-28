package coverage

import (
	"time"

	"github.com/google/uuid"
)

// Observation 为经过 TDengine 实写的连接变更，状态与代次的排序和原始历史查询一致。
type Observation struct {
	TenantID, ProductID, DeviceID uuid.UUID
	At                            time.Time
	Epoch                         int64
	State                         string
}

// Rank 将协议状态映射为同一连接代次内的生效顺序。不能直接使用协议枚举值。
func (o Observation) Rank() int64 {
	switch o.State {
	case "online":
		return 1
	case "sleep":
		return 2
	case "offline":
		return 3
	}
	return 0
}

// Valid 检查可用于折叠的连接基线，空前缀不得附带虚构的变化时间。
func (p Prefix) Valid() bool {
	if !p.Verified || p.CutAt.IsZero() {
		return false
	}
	if p.Epoch == 0 {
		return p.Rank == 0 && p.EffectiveAt.IsZero()
	}
	return p.Epoch > 0 && p.Rank >= 1 && p.Rank <= 3 && !p.EffectiveAt.IsZero() && p.EffectiveAt.Before(p.CutAt)
}

// Observe 只折叠严格早于截点的真实记录。等对仅保留最早生效时刻，重投永不续期。
func (p *Prefix) Observe(o Observation) error {
	rank := o.Rank()
	if rank == 0 || o.Epoch <= 0 || o.At.IsZero() {
		return ErrEvidence
	}
	if !p.Verified || !o.At.Before(p.CutAt) {
		return nil
	}
	if o.Epoch > p.Epoch || o.Epoch == p.Epoch &&
		(rank > p.Rank || rank == p.Rank && o.At.Before(p.EffectiveAt)) {
		p.Epoch, p.Rank, p.EffectiveAt = o.Epoch, rank, o.At
	}
	return nil
}
