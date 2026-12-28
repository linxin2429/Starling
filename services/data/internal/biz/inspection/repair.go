package inspection

import (
	"context"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

// PrefixRepair 是操作员核对停写、排空和来源代次后明确提交的一批受损设备。
type PrefixRepair struct {
	TenantID, SourceEpoch, CheckpointID uuid.UUID
	DeviceIDs                           []uuid.UUID
	Quiesced                            bool
}

// Validate 不支持隐式租户、产品范围、通配符或跨页修复。
func (r PrefixRepair) Validate() error {
	if !r.Quiesced || len(r.DeviceIDs) == 0 || len(r.DeviceIDs) > FoldDevices {
		return biz.ErrPermissionDenied
	}
	ids := append([]uuid.UUID{r.TenantID, r.SourceEpoch, r.CheckpointID}, r.DeviceIDs...)
	seen := make(map[uuid.UUID]bool, len(ids))
	for _, id := range ids {
		if id.Version() != 7 || id.Variant() != uuid.RFC4122 || seen[id] {
			return biz.ErrPermissionDenied
		}
		seen[id] = true
	}
	return nil
}

// RepairPoint 是读取 device 前的主库快照。静止期间不应有任何设备状态版本变化。
type RepairPoint struct {
	CutAt                                 time.Time
	Revision, RouteRevision, LeaseVersion int64
	Versions                              map[uuid.UUID]int64
}

// RepairStore 在真实主库上两次验证同一个截点及全部水位，确认后按设备提交。
type RepairStore interface {
	CheckRepair(context.Context, PrefixRepair) (RepairPoint, error)
	CommitRepair(context.Context, PrefixRepair, RepairPoint, []Seed) (int, error)
}

// RepairPrefixes 只读指定设备，核对当前授权、目标清单和连接状态后一次提交。
func RepairPrefixes(ctx context.Context, store RepairStore, devices query.CurrentTargets, r PrefixRepair) (int, error) {
	if err := r.Validate(); err != nil {
		return 0, err
	}
	point, err := store.CheckRepair(ctx, r)
	if err != nil {
		return 0, err
	}
	actor := query.Actor{TenantID: r.TenantID, Scope: query.Scope{DataScope: principal.ScopeAll, RequireCurrent: true}}
	read, cancel := context.WithTimeout(ctx, 5*time.Second)
	page, err := devices.CurrentTargets(read, actor, query.Selection{IDs: slices.Clone(r.DeviceIDs)})
	cancel()
	if err != nil {
		return 0, err
	}
	if len(page.Items) != len(r.DeviceIDs) || page.Next != "" {
		return 0, biz.ErrCoverageIncomplete
	}
	for _, d := range page.Items {
		if !slices.Contains(r.DeviceIDs, d.DeviceID) || !d.CreatedAt.Before(point.CutAt) {
			return 0, biz.ErrCoverageIncomplete
		}
	}
	b := Baseline{TenantID: r.TenantID, SourceEpoch: r.SourceEpoch, CutAt: point.CutAt}
	seeds, err := baselineEvidence(ctx, devices, b, page)
	if err != nil {
		return 0, err
	}
	return store.CommitRepair(ctx, r, point, seeds)
}
