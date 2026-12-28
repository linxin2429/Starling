package inspection

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/coverage"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

// Baseline 对应一次租户的静止切换或滚动折叠。未完成的批次不能复用上次分页的快照。
type Baseline struct {
	TenantID, SourceEpoch, BatchID, FoldAfter uuid.UUID
	CutAt, FinishedAt, Target                 time.Time
	LeaseVersion, Revision, RouteRevision     int64
}

// Seed 仅保存经两次核对的设备身份和实际起算边界。
type Seed struct {
	query.Target
	Prefix    coverage.Prefix
	CreatedAt time.Time
	Creation  bool
}

// Devices 的枚举调用不取状态。强读只允许当前页的明确 ID。
type Devices interface {
	query.CurrentTargets
	BaselinePage(context.Context, uuid.UUID, string) (query.TargetPage, error)
}

// Seeds 将候选页和批次完成标志分开保存，提交时必须检查租约和来源。
type Seeds interface {
	ClaimBaseline(context.Context, uuid.UUID) (Baseline, error)
	StageBaseline(context.Context, Baseline, []Seed, bool) error
}

// SeedPage 按当前强读结果核对枚举快照，不能将缺设备、禁用变化、跨切点连接解释为空。
func SeedPage(b Baseline, enumerated, current query.TargetPage) ([]Seed, error) {
	if b.CutAt.IsZero() || len(enumerated.Items) > PageSize || current.Next != "" ||
		len(current.Items) != len(enumerated.Items) {
		return nil, biz.ErrCoverageIncomplete
	}
	ids := make(map[uuid.UUID]query.Device, len(enumerated.Items))
	for _, d := range enumerated.Items {
		ids[d.DeviceID] = d
	}
	seeds := make([]Seed, 0, len(current.Items))
	for _, d := range current.Items {
		old, ok := ids[d.DeviceID]
		if !ok || !sameDevice(d, old) {
			return nil, biz.ErrCoverageIncomplete
		}
		delete(ids, d.DeviceID)
		p := coverage.Prefix{Verified: true, CutAt: b.CutAt, Epoch: d.Epoch, Rank: d.Rank, EffectiveAt: d.ChangedAt}
		creation := !d.CreatedAt.Before(b.CutAt)
		if creation {
			// 切换后创建的设备只从自身创建边界开始，不能反推此前的连接状态。
			p = coverage.Prefix{Verified: true, CutAt: d.CreatedAt}
		} else if !b.FinishedAt.IsZero() {
			continue
		}
		if !p.Valid() {
			return nil, biz.ErrCoverageIncomplete
		}
		seeds = append(seeds, Seed{Target: d.Target, Prefix: p, CreatedAt: d.CreatedAt, Creation: creation})
	}
	return seeds, nil
}

func sameDevice(d, old query.Device) bool {
	return d.DeviceID != uuid.Nil && d.ProductID != uuid.Nil && d.ProductID == old.ProductID &&
		d.Disabled == old.Disabled && !d.CreatedAt.IsZero() && d.CreatedAt.Equal(old.CreatedAt)
}

func baselineEvidence(ctx context.Context, devices query.CurrentTargets, b Baseline,
	page query.TargetPage,
) ([]Seed, error) {
	if len(page.Items) == 0 {
		return nil, nil
	}
	actor := query.Actor{TenantID: b.TenantID, Scope: query.Scope{DataScope: principal.ScopeAll, RequireCurrent: true}}
	sel := query.Selection{IDs: make([]uuid.UUID, len(page.Items)), Connectivity: b.FinishedAt.IsZero()}
	for i, d := range page.Items {
		sel.IDs[i] = d.DeviceID
	}
	read, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	current, err := devices.CurrentTargets(read, actor, sel)
	if err != nil {
		return nil, err
	}
	return SeedPage(b, page, current)
}

// CollectSeeds 一页强读一次，最后一页才允许原子发布。中途接管须重新从第一页开始。
func CollectSeeds(ctx context.Context, store Seeds, devices Devices, b Baseline) error {
	tokens := map[string]bool{}
	token := ""
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		tokens[token] = true
		read, cancel := context.WithTimeout(ctx, 5*time.Second)
		page, err := devices.BaselinePage(read, b.TenantID, token)
		cancel()
		if err != nil {
			return err
		}
		if len(page.Items) > PageSize || page.Next != "" && (tokens[page.Next] || len(page.Items) == 0) {
			return biz.ErrCoverageIncomplete
		}
		seeds, err := baselineEvidence(ctx, devices, b, page)
		if err != nil {
			return err
		}
		if err := store.StageBaseline(ctx, b, seeds, page.Next == ""); err != nil {
			return err
		}
		if page.Next == "" {
			return nil
		}
		token = page.Next
	}
}
