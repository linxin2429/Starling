// Package query 实现 data-api 的设备可见性检查、时序查询资源预算和多库归并规则。
package query

import (
	"context"
	"errors"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/data/internal/biz"
)

// Scope 是签发者给出的数据范围快照，部门层级只在 device 展开。
type Scope struct {
	DataScope      principal.DataScope
	DepartmentIDs  []string
	Creator        string
	RequireCurrent bool
	OrgTreeVersion int64
}

func (s Scope) equal(other Scope) bool {
	return s.DataScope == other.DataScope && s.Creator == other.Creator &&
		s.RequireCurrent == other.RequireCurrent && s.OrgTreeVersion == other.OrgTreeVersion &&
		slices.Equal(s.DepartmentIDs, other.DepartmentIDs)
}

// Actor 将查询的租户与可见性快照绑定，租户不能从请求参数中取得。
type Actor struct {
	TenantID uuid.UUID
	Scope    Scope
}

// Caller 从已通过方法权限校验的用户或应用提取快照。
func Caller(ctx context.Context) (Actor, error) {
	p, ok := principal.From(ctx)
	if !ok {
		return Actor{}, errorx.Unauthenticated(errorx.ReasonUnauthenticated, "缺少调用主体")
	}
	id, err := idgen.Parse(p.TenantID)
	if err != nil || id == uuid.Nil || (p.Type != principal.TypeUser && p.Type != principal.TypeApp) {
		return Actor{}, biz.ErrPermissionDenied
	}
	s := Scope{DataScope: p.DataScope, DepartmentIDs: slices.Clone(p.OrgIDs)}
	switch {
	case p.Type == principal.TypeUser && p.PlatformAdmin:
		s.DataScope = principal.ScopeAll
	case p.DataScope == principal.ScopeSelf:
		s.Creator = authz.CreatedBy(p)
		if s.Creator == "" {
			s.DataScope = principal.ScopeUnspecified
		}
	case p.DataScope < principal.ScopeAll || p.DataScope > principal.ScopeCustom:
		s.DataScope = principal.ScopeUnspecified
	}
	return Actor{TenantID: id, Scope: s}, nil
}

// Targets 返回可见设备到产品的映射。每次都用传入的范围查询 device，不缓存结果。
type Targets interface {
	Lookup(ctx context.Context, actor Actor, ids []uuid.UUID) (map[uuid.UUID]uuid.UUID, error)
}

// Target 为已核实可见的设备。
type Target struct{ DeviceID, ProductID uuid.UUID }

type resolution struct {
	page TargetPage
	err  error
}

type waiting struct {
	scope     Scope
	selection Selection
	ids       []uuid.UUID
	done      <-chan struct{}
	deadline  time.Time
	reply     chan resolution
}

// Visibility 将同一租户的解析串行化。队列只合并尚未发出的请求。
type Visibility struct {
	source  Targets
	timeout time.Duration
	clock   clock.Clock
	wg      sync.WaitGroup
	mu      sync.Mutex // 保护 queues 与 closed，确保关闭后不再增加工作协程。
	queues  map[uuid.UUID][]*waiting
	closed  bool
}

// NewVisibility 创建解析器。每个活跃租户一个协程，队列为空时自动退出。服务停止后调用 Close。
func NewVisibility(source Targets, timeout time.Duration, clk clock.Clock) *Visibility {
	return &Visibility{source: source, timeout: timeout, clock: clk, queues: make(map[uuid.UUID][]*waiting)}
}

// Close 停止接收新请求并等待已有队列退出。
func (v *Visibility) Close() {
	v.mu.Lock()
	v.closed = true
	v.mu.Unlock()
	v.wg.Wait()
}

// Resolve 按请求顺序返回全部设备。任意设备不可见或与指定产品不符都使整批失败。
func (v *Visibility) Resolve(ctx context.Context, actor Actor, ids []uuid.UUID, product uuid.UUID) ([]Target, error) {
	if !actor.Scope.RequireCurrent {
		page, err := v.request(ctx, actor, Selection{IDs: ids})
		if err != nil {
			return nil, err
		}
		return verify(ids, product, page.products())
	}
	info, err := v.Current(ctx, actor, ids, product)
	if err != nil {
		return nil, err
	}
	out := make([]Target, len(info))
	for i, t := range info {
		out[i] = t.Target
	}
	return out, nil
}

func (v *Visibility) request(ctx context.Context, actor Actor, sel Selection) (TargetPage, error) {
	ids := sel.IDs
	if len(ids) == 0 && !sel.Enumerate || len(ids) > 1000 || actor.TenantID == uuid.Nil ||
		actor.Scope.DataScope == principal.ScopeUnspecified {
		if !actor.Scope.RequireCurrent {
			return TargetPage{}, missingDevices(ids)
		}
		return TargetPage{}, biz.ErrDeviceNotFound
	}
	q := &waiting{
		scope: actor.Scope, selection: sel, ids: slices.Clone(ids),
		done: ctx.Done(), reply: make(chan resolution, 1),
	}
	q.deadline, _ = ctx.Deadline()
	v.mu.Lock()
	if v.closed {
		v.mu.Unlock()
		return TargetPage{}, biz.ErrUnavailable
	}
	queue, active := v.queues[actor.TenantID]
	v.queues[actor.TenantID] = append(queue, q)
	if !active {
		// 合并调用有自己的截止时间，首个请求取消不应中断同批的其他请求。
		v.wg.Go(func() { v.drain(context.WithoutCancel(ctx), actor.TenantID) })
	}
	v.mu.Unlock()
	select {
	case <-ctx.Done():
		return TargetPage{}, ctx.Err()
	case r := <-q.reply:
		if r.err != nil {
			return TargetPage{}, r.err
		}
		return r.page, nil
	}
}

func verify(ids []uuid.UUID, product uuid.UUID, products map[uuid.UUID]uuid.UUID) ([]Target, error) {
	out := make([]Target, len(ids))
	var missing []uuid.UUID
	for i, id := range ids {
		pid := products[id]
		if pid == uuid.Nil || product != uuid.Nil && pid != product {
			missing = append(missing, id)
		}
		out[i] = Target{DeviceID: id, ProductID: pid}
	}
	if len(missing) > 0 {
		return nil, missingDevices(missing)
	}
	return out, nil
}

func missingDevices(ids []uuid.UUID) error {
	names := make([]string, min(len(ids), 10))
	for i := range names {
		names[i] = "devices/" + ids[i].String()
	}
	return biz.ErrDeviceNotFound.WithMetadata("devices", strings.Join(names, ","))
}

func (v *Visibility) drain(ctx context.Context, tenant uuid.UUID) {
	for {
		batch, ids := v.take(tenant)
		if len(batch) == 0 {
			return
		}
		products, err := v.lookup(ctx, Actor{TenantID: tenant, Scope: batch[0].scope}, ids, batch)
		for _, q := range batch {
			q.reply <- resolution{products, err}
		}
	}
}

func (v *Visibility) take(tenant uuid.UUID) ([]*waiting, []uuid.UUID) {
	v.mu.Lock()
	defer v.mu.Unlock()
	queue := v.queues[tenant]
	var batch []*waiting
	var ids []uuid.UUID
	seen := make(map[uuid.UUID]bool)
	for len(queue) > 0 {
		q := queue[0]
		select {
		case <-q.done:
			queue = queue[1:]
			continue
		default:
		}
		if len(batch) > 0 && (!q.scope.equal(batch[0].scope) || q.selection.Enumerate || batch[0].selection.Enumerate ||
			q.selection.Connectivity != batch[0].selection.Connectivity) {
			break
		}
		before := len(ids)
		for _, id := range q.ids {
			if !seen[id] {
				seen[id] = true
				ids = append(ids, id)
			}
		}
		if len(ids) > 1000 {
			ids = ids[:before]
			break
		}
		batch = append(batch, q)
		queue = queue[1:]
	}
	if len(batch) == 0 {
		delete(v.queues, tenant)
	} else {
		v.queues[tenant] = queue
	}
	return batch, ids
}

func (v *Visibility) retryable(batch []*waiting, delay time.Duration) bool {
	// 独立调用的剩余预算充足时，还要求至少一位申请者能等到重试。
	for _, q := range batch {
		select {
		case <-q.done:
			continue
		default:
		}
		if q.deadline.IsZero() || v.clock.Until(q.deadline) > delay {
			return true
		}
	}
	return false
}

func (v *Visibility) lookup(ctx context.Context, a Actor, ids []uuid.UUID, batch []*waiting) (
	TargetPage, error,
) {
	ctx, cancel := context.WithTimeout(ctx, v.timeout)
	defer cancel()
	sel := batch[0].selection
	sel.IDs = ids
	products, err := v.resolve(ctx, a, sel)
	if !errors.Is(err, biz.ErrRateLimited) {
		return products, err
	}
	delay := time.Duration(50+rand.IntN(101)) * time.Millisecond //nolint:gosec // 仅用于限流重试抖动。
	if deadline, ok := ctx.Deadline(); ok && v.clock.Until(deadline) <= delay || !v.retryable(batch, delay) {
		return TargetPage{}, err
	}
	timer := v.clock.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C():
		return v.resolve(ctx, a, sel)
	case <-ctx.Done():
		return TargetPage{}, err
	}
}
