package biz

import (
	"context"
	"slices"
	"time"

	"github.com/google/uuid"
)

// ScopeSection 标明当前快照段，各段按固定顺序读取。
type ScopeSection int32

// 目录三个投影段。
const (
	ScopeDevices ScopeSection = iota + 1
	ScopeGroups
	ScopeMembers
)

// MaxSize 返回各段单页记录数上限。
func (s ScopeSection) MaxSize() int {
	switch s {
	case ScopeDevices:
		return 256
	case ScopeGroups:
		return 500
	case ScopeMembers:
		return 1000
	default:
		return 0
	}
}

// ScopeWatermark 为一次主库快照中的保留起点和提交终点。
type ScopeWatermark struct {
	FloorSeq, HeadSeq int64
}

// ScopePosition 是设备或分组主键和静态成员复合键。首段首次调用时 BaseSeq 尚未固定。
type ScopePosition struct {
	BaseSeq      int64
	ID, DeviceID uuid.UUID
}

// ChangePosition 是最后一项及其事务的连续性证据。Ordinal 为当前项的零基编号。
type ChangePosition struct {
	Seq                int64
	Ordinal, PartCount int32
	ChangedAt          time.Time
}

// ChangeQuery 以原始起点和固定上界绑定日志页，翻页时继续检查原起点是否已被清理。
type ChangeQuery struct {
	After, Through int64
	Position       *ChangePosition
	Limit          int
}

// ChangePage 是经过完整性检查的有序日志页，允许在同一个事务中间分页。
type ChangePage struct {
	ScopeWatermark
	Through int64
	Changes []ScopeChange
	More    bool
}

// ScopeSelection 指明要按同一快照复核的对象与可选连接状态。
type ScopeSelection struct {
	Devices, Groups     []uuid.UUID
	IncludeConnectivity bool
}

// ScopeBatch 按指定顺序保留缺失位置，每个设备的成员位图按输入分组的下标编码。
type ScopeBatch struct {
	Seq        int64
	Devices    []ScopeDevice
	Groups     []ScopeGroup
	Membership []uint32
}

// ScopeReader 只读取主库的范围时钟、最小投影与变化日志。
type ScopeReader interface {
	Watermark(ctx context.Context, tenant uuid.UUID) (ScopeWatermark, error)
	Rows(ctx context.Context, tenant uuid.UUID, section ScopeSection, pos ScopePosition, limit int) ([]ScopeRow, error)
	Changes(ctx context.Context, tenant uuid.UUID, q ChangeQuery) ([]ScopeChange, error)
	Batch(ctx context.Context, tenant uuid.UUID, q ScopeSelection) (*ScopeBatch, error)
}

// RuleScopeUsecase 复用范围查询名额，每个请求在一个短快照事务中读取。
type RuleScopeUsecase struct {
	tx      Transactor
	repo    ScopeReader
	limiter QueryLimiter
}

// NewRuleScopeUsecase 创建规则范围查询用例。
func NewRuleScopeUsecase(tx Transactor, r ScopeReader, l QueryLimiter) *RuleScopeUsecase {
	return &RuleScopeUsecase{tx: tx, repo: r, limiter: l}
}

func (u *RuleScopeUsecase) read(ctx context.Context, tenant uuid.UUID,
	fn func(context.Context, ScopeWatermark) error,
) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	release, err := u.limiter.Acquire(ctx, tenant, QueryOpTargets)
	if err != nil {
		return err
	}
	defer release()
	err = u.tx.InSnapshot(ctx, tenant, func(ctx context.Context) error {
		w, err := u.repo.Watermark(ctx, tenant)
		if err != nil {
			return err
		}
		if w.FloorSeq < 0 || w.HeadSeq < w.FloorSeq {
			return ErrRuleScopeGap
		}
		return fn(ctx, w)
	})
	if StatementTimedOut(ctx, err) {
		return ErrTimeout.WithCause(err)
	}
	return err
}

func scopeLimit(n, maximum int) int {
	if n == 0 {
		return maximum
	}
	return min(n, maximum)
}

// Rows 在第一个设备页固定 S，后续页允许读到更高水位，最后必须按原始 S 追赶连续日志。
func (u *RuleScopeUsecase) Rows(ctx context.Context, tenant uuid.UUID, section ScopeSection,
	pos *ScopePosition, limit int,
) (
	[]ScopeRow, int64, bool, error,
) {
	if section.MaxSize() == 0 || limit < 0 || (pos == nil && section != ScopeDevices) {
		return nil, 0, false, InvalidField("section", "须从设备段开始，后续段使用上一页令牌")
	}
	limit = scopeLimit(limit, section.MaxSize())
	var rows []ScopeRow
	var cur ScopePosition
	err := u.read(ctx, tenant, func(ctx context.Context, w ScopeWatermark) error {
		cur.BaseSeq = w.HeadSeq
		if pos != nil {
			cur = *pos
			if cur.BaseSeq < w.FloorSeq || cur.BaseSeq > w.HeadSeq {
				return ErrRuleScopeGap
			}
		}
		var err error
		rows, err = u.repo.Rows(ctx, tenant, section, cur, limit+1)
		return err
	})
	if err != nil {
		return nil, 0, false, err
	}
	return rows[:min(len(rows), limit)], cur.BaseSeq, len(rows) > limit, nil
}

// Changes 从 after 后第一项开始，逐页核对水位、分量与单调时刻。日志缺项不得前进。
func (u *RuleScopeUsecase) Changes(ctx context.Context, tenant uuid.UUID, q ChangeQuery) (*ChangePage, error) {
	if q.After < 0 || q.Through < 0 || q.Limit < 0 {
		return nil, InvalidField("after_seq", "序号与页大小必须非负")
	}
	q.Limit = scopeLimit(q.Limit, 256)
	var page ChangePage
	err := u.read(ctx, tenant, func(ctx context.Context, w ScopeWatermark) error {
		if q.Through == 0 && q.Position == nil {
			q.Through = w.HeadSeq
		}
		if q.After < w.FloorSeq || q.After > q.Through || q.Through > w.HeadSeq {
			return ErrRuleScopeGap
		}
		page = ChangePage{ScopeWatermark: w, Through: q.Through}
		if q.After == q.Through && q.Position == nil {
			return nil
		}
		var err error
		page.Changes, err = u.repo.Changes(ctx, tenant, q)
		if err != nil {
			return err
		}
		return page.check(q)
	})
	if err != nil {
		return nil, err
	}
	return &page, nil
}

func (p *ChangePage) check(q ChangeQuery) error {
	previous := ChangePosition{Seq: q.After, Ordinal: -1}
	if q.Position != nil {
		previous = *q.Position
	}
	for _, c := range p.Changes {
		if !previous.accept(c) || c.Seq > q.Through {
			return ErrRuleScopeGap
		}
	}
	p.More = previous.Seq < q.Through || previous.Ordinal+1 != previous.PartCount
	if len(p.Changes) == 0 || (p.More && len(p.Changes) < q.Limit) {
		return ErrRuleScopeGap
	}
	return nil
}

func (p *ChangePosition) accept(c ScopeChange) bool {
	if c.PartCount <= 0 || c.Ordinal < 0 || c.Ordinal >= c.PartCount || c.ChangedAt.IsZero() {
		return false
	}
	if p.Ordinal+1 == p.PartCount {
		if c.Seq != p.Seq+1 || c.Ordinal != 0 || !c.ChangedAt.After(p.ChangedAt) {
			return false
		}
	} else if p.Seq != c.Seq || c.Ordinal != p.Ordinal+1 || p.PartCount != c.PartCount ||
		!p.ChangedAt.Equal(c.ChangedAt) {
		return false
	}
	*p = ChangePosition{Seq: c.Seq, Ordinal: c.Ordinal, PartCount: c.PartCount, ChangedAt: c.ChangedAt}
	return true
}

// Batch 在同一快照复核局部对象。响应水位仅标明该批观察点，不可用于全量追赶。
func (u *RuleScopeUsecase) Batch(ctx context.Context, tenant uuid.UUID, q ScopeSelection) (*ScopeBatch, error) {
	if len(q.Devices) < 1 || len(q.Devices) > 256 || len(q.Groups) > 32 ||
		slices.Contains(q.Devices, uuid.Nil) || slices.Contains(q.Groups, uuid.Nil) {
		return nil, InvalidField("device_ids", "提供一到 256 个设备 ID 和不超过 32 个分组 ID")
	}
	var out *ScopeBatch
	err := u.read(ctx, tenant, func(ctx context.Context, w ScopeWatermark) error {
		var err error
		out, err = u.repo.Batch(ctx, tenant, q)
		if err != nil {
			return err
		}
		out.Seq = w.HeadSeq
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}
