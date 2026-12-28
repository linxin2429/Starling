package query

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/services/data/internal/biz"
)

// Selection 只有后台内部入口可枚举产品设备或读取基线连接状态。
type Selection struct {
	IDs                     []uuid.UUID
	ProductKey, PageToken   string
	PageSize                int
	Enumerate, Connectivity bool
}

// Device 由同一次主库快照给出身份、创建边界和可选的连接状态。
type Device struct {
	Target
	CreatedAt, ChangedAt time.Time
	Epoch, Rank          int64
	Disabled             bool
}

// TargetPage 是一页已核实目标。明确 ID 查询的响应没有后续页。
type TargetPage struct {
	Items []Device
	Next  string
}

// CurrentTargets 返回主库当前可见目标和必要的不可变元数据。
type CurrentTargets interface {
	CurrentTargets(ctx context.Context, a Actor, sel Selection) (TargetPage, error)
}

func (page TargetPage) products() map[uuid.UUID]uuid.UUID {
	products := make(map[uuid.UUID]uuid.UUID, len(page.Items))
	for _, d := range page.Items {
		products[d.DeviceID] = d.ProductID
	}
	return products
}

func (v *Visibility) resolve(ctx context.Context, a Actor, sel Selection) (TargetPage, error) {
	if a.Scope.RequireCurrent {
		src, ok := v.source.(CurrentTargets)
		if !ok {
			return TargetPage{}, biz.ErrUnavailable
		}
		return src.CurrentTargets(ctx, a, sel)
	}
	products, err := v.source.Lookup(ctx, a, sel.IDs)
	page := TargetPage{Items: make([]Device, 0, len(products))}
	for id, pid := range products {
		page.Items = append(page.Items, Device{Target: Target{id, pid}})
	}
	return page, err
}

// Current 以入参顺序返回完整的强复核结果，任何缺失只报合并后的错误。
func (v *Visibility) Current(ctx context.Context, a Actor, ids []uuid.UUID, product uuid.UUID) ([]Device, error) {
	page, err := v.Select(ctx, a, Selection{IDs: ids})
	if err != nil {
		return nil, err
	}
	if len(page.Items) != len(ids) {
		return nil, biz.ErrDeviceNotFound
	}
	for _, d := range page.Items {
		if product != uuid.Nil && d.ProductID != product {
			return nil, biz.ErrDeviceNotFound
		}
	}
	return page.Items, nil
}

// Select 按给定范围返回当前可见子集。合并的调用只返回本请求的候选。
func (v *Visibility) Select(ctx context.Context, a Actor, sel Selection) (TargetPage, error) {
	if !a.Scope.RequireCurrent {
		return TargetPage{}, biz.ErrPermissionDenied
	}
	page, err := v.request(ctx, a, sel)
	if err != nil || sel.Enumerate {
		return page, err
	}
	index := make(map[uuid.UUID]Device, len(page.Items))
	for _, d := range page.Items {
		index[d.DeviceID] = d
	}
	out := TargetPage{Items: make([]Device, 0, len(sel.IDs))}
	for _, id := range sel.IDs {
		if d, ok := index[id]; ok {
			out.Items = append(out.Items, d)
		}
	}
	return out, nil
}
