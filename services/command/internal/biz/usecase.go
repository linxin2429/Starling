package biz

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
)

// UseCase 处理请求、设备事件与定时器到期。
type UseCase struct {
	Dependencies
	opts                 Options
	syncLimit, listLimit concurrency
	workers              sync.WaitGroup
	circuits             circuitCache
}

// New 注入存储、外部依赖和时钟。
func New(deps Dependencies, opts Options) *UseCase {
	return &UseCase{
		Dependencies: deps, opts: opts,
		syncLimit: concurrency{max: opts.MaxSync, perTenant: opts.MaxSyncPerTenant},
		listLimit: concurrency{perTenant: opts.MaxListsPerTenant},
	}
}

// Wait 在停止接收请求后等待所有已经启动的同步下发完成记账。
func (u *UseCase) Wait() { u.workers.Wait() }

type concurrency struct {
	mu                     sync.Mutex
	max, perTenant, active int
	byTenant               map[uuid.UUID]int
}

func (l *concurrency) acquire(tenant uuid.UUID) (func(), error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if (l.max > 0 && l.active >= l.max) || l.byTenant[tenant] >= l.perTenant {
		return nil, RateLimited(time.Second)
	}
	if l.byTenant == nil {
		l.byTenant = make(map[uuid.UUID]int)
	}
	l.active++
	l.byTenant[tenant]++
	return func() {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.active--
		l.byTenant[tenant]--
		if l.byTenant[tenant] == 0 {
			delete(l.byTenant, tenant)
		}
	}, nil
}

type actor struct {
	*principal.Principal
	tenant uuid.UUID
}

func caller(ctx context.Context) (actor, error) {
	p, ok := principal.From(ctx)
	if !ok || (p.Type != principal.TypeUser && p.Type != principal.TypeApp) {
		return actor{}, ErrDenied
	}
	if p.Type == principal.TypeUser && p.PlatformAdmin {
		// 与 device 的 SnapshotOf 保持一致，避免修改 context 中共享的主体。
		admin := *p
		admin.DataScope = principal.ScopeAll
		p = &admin
	}
	if p.DataScope < principal.ScopeAll || p.DataScope > principal.ScopeCustom {
		return actor{}, ErrDenied
	}
	tid, err := idgen.Parse(p.TenantID)
	if err != nil || tid == uuid.Nil {
		return actor{}, ErrDenied
	}
	if id, err := idgen.Parse(p.ID); err != nil || id == uuid.Nil {
		return actor{}, ErrDenied
	}
	return actor{p, tid}, nil
}

func (a actor) creator() string {
	if a.Type == principal.TypeService && a.ID == "rule" {
		return RuleCreator
	}
	return a.Type.String() + ":" + a.ID
}

func (c *Command) device() Key  { return Key{TenantID: c.TenantID, ID: c.DeviceID} }
func (c *Command) product() Key { return Key{TenantID: c.TenantID, ID: c.ProductID} }

// Request 是去掉 request_id 后的确定性摘要及其作用域。
type Request struct {
	Method string
	ID     uuid.UUID
	Hash   [32]byte
}

// SavedRequest 在异步指令首次下发失败时另外保留首次请求的错误。
type SavedRequest struct {
	Resource    uuid.UUID
	Hash        [32]byte
	ErrorReason string
}

func (u *UseCase) existing(ctx context.Context, tid uuid.UUID, r Request) (SavedRequest, error) {
	if r.ID == uuid.Nil {
		return SavedRequest{}, nil
	}
	existing, err := u.Store.Request(ctx, tid, r)
	if err != nil {
		return SavedRequest{}, ErrUnavailable.WithCause(err)
	}
	if existing.Resource != uuid.Nil && existing.Hash != r.Hash {
		return SavedRequest{}, errorx.InvalidField("request_id", "与首次请求参数不一致")
	}
	return existing, nil
}

// 依赖超时统一表明此次请求未提交，不向网关返回结果未知的 TIMEOUT。
func beforeWrite(err error) error {
	switch {
	case err == nil, errors.Is(err, ErrProductNotFound), errors.Is(err, ErrDeviceNotFound),
		errorx.IsReason(err, errorx.ReasonRateLimited):
		return err
	default:
		return ErrUnavailable.WithCause(err)
	}
}
