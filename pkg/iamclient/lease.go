package iamclient

import (
	"context"
	"maps"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/mq"
)

const (
	// GrantLifetime 是本地匹配与订阅连接租约上限，从发起 IAM 复核时计算。
	GrantLifetime = 5 * time.Second
	// GrantRefreshInterval 是读模型与连接在持有租约期间的主动复核间隔。
	GrantRefreshInterval = 2 * time.Second
)

// GrantLeases 将本地授权有效期与撤销广播、近期强读的版本绑定。只记录防回退所需的代次和顺序，
// 不缓存可重用的授权。每次 Check 均强读，续租和派发由调用方带原授权的三项代次。
type GrantLeases struct {
	client *Client
	clk    clock.Clock

	mu        sync.RWMutex
	active    map[string]*generation
	nextSweep time.Time
}

// 每次失效使该租户的在途和已持有租约都失效，新的请求用另一代，旧标识不会被复用。
type generation struct {
	lastUse                 time.Time
	sequence                uint64
	tenantEpoch, grantEpoch int64
	subjects                map[grantIdentity]observedPrincipal
	checks                  map[grantClaim]observedCheck
}

// NewGrantLeases 创建租约管理器。服务启动时应将 Handlers 加入 IAM 的广播订阅。
func NewGrantLeases(client *Client, clk clock.Clock) *GrantLeases {
	return &GrantLeases{client: client, clk: clk, active: make(map[string]*generation)}
}

// GrantLease 是本次复核整批获准时的短期凭据，只能用于原请求与同一批已领取的业务意图。
// 零值和任何拒绝项均不允许派发。各业务仍须独立核对数据范围和本地启用状态。
type GrantLease struct {
	owner        *GrantLeases
	tenant       string
	gen          *generation
	sequence     uint64
	snapshot     *grantSnapshot
	start, until time.Time
}

// Valid 判断本地匹配或订阅连接的租约是否仍然有效。
func (l GrantLease) Valid() bool { return l.validFor(GrantLifetime) }

// CanDispatch 判断本批待派发动作能否开始写出，不得用于其他动作或下一次尝试。
func (l GrantLease) CanDispatch() bool { return l.validFor(GrantTimeout) }

func (l GrantLease) validFor(limit time.Duration) bool {
	if l.owner == nil {
		return false
	}
	l.owner.mu.RLock()
	defer l.owner.mu.RUnlock()
	return l.current(limit) && l.gen.matches(l)
}

func (l GrantLease) current(limit time.Duration) bool {
	now := l.owner.clk.Now()
	return l.owner.active[l.tenant] == l.gen && !now.Before(l.start) &&
		now.Before(l.start.Add(limit)) && now.Before(l.until)
}

// Check 发起一次强复核。广播与在途响应交错时丢弃响应。某项明确失权时仍返回完整批次，
// 但不会建立整批租约，调用方仅可依据结果重新组织未失权的业务意图并发起新检查。
func (g *GrantLeases) Check(ctx context.Context, req *iamv1.BatchCheckGrantsRequest,
) (*iamv1.BatchCheckGrantsResponse, GrantLease, error) {
	lease := g.begin(req.GetTenantId())
	resp, err := g.client.BatchCheckGrants(ctx, req)
	if err != nil {
		return nil, GrantLease{}, err
	}
	allowed := true
	for _, item := range resp.GetResults() {
		allowed = allowed && item.GetAllowed()
		if exp := item.GetExpireTime(); exp != nil && exp.AsTime().Before(lease.until) {
			lease.until = exp.AsTime()
		}
	}
	lease.snapshot = snapshotOf(req, resp)
	if !g.observe(lease, req, resp) {
		return nil, GrantLease{}, errorx.Unavailable(errorx.ReasonUnavailable, "授权复核已失效")
	}
	if !allowed {
		return resp, GrantLease{}, nil
	}
	return resp, lease, nil
}

func (g *GrantLeases) begin(tenant string) GrantLease {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.clk.Now()
	if !now.Before(g.nextSweep) {
		maps.DeleteFunc(g.active, func(_ string, gen *generation) bool {
			if now.Sub(gen.lastUse) >= GrantLifetime {
				return true
			}
			gen.sweep(now)
			return false
		})
		g.nextSweep = now.Add(GrantLifetime)
	}
	gen := g.active[tenant]
	if gen == nil {
		gen = &generation{
			subjects: make(map[grantIdentity]observedPrincipal),
			checks:   make(map[grantClaim]observedCheck),
		}
		g.active[tenant] = gen
	}
	gen.lastUse = now
	gen.sequence++
	return GrantLease{
		owner: g, tenant: tenant, gen: gen, sequence: gen.sequence,
		start: now, until: now.Add(GrantLifetime),
	}
}

type grantInvalidator struct {
	leases             *GrantLeases
	subject, eventType string
	payload            func() proto.Message
}

// Handlers 返回租户停用、令牌吊销、角色权限和应用权限四类失效处理器。
// 与普通鉴权器的 PermissionHandler 同时注册，不依赖广播顺序，也不用广播授予权限。
func (g *GrantLeases) Handlers() []Handler {
	return []Handler{
		grantInvalidator{
			g, SubjectPermissionChanged, TypePermissionChanged,
			func() proto.Message { return &iamv1.PermissionChangedPayload{} },
		},
		grantInvalidator{
			g, SubjectAppChanged, TypeAppChanged,
			func() proto.Message { return &iamv1.AppChangedPayload{} },
		},
		grantInvalidator{
			g, "dom.iam.token.revoked", "iot.iam.token.revoked.v1",
			func() proto.Message { return &iamv1.TokenRevokedPayload{} },
		},
		grantInvalidator{
			g, "dom.iam.tenant.disabled", "iot.iam.tenant.disabled.v1",
			func() proto.Message { return &iamv1.TenantStateChangedPayload{} },
		},
	}
}

func (h grantInvalidator) Subject() string { return h.subject }

func (h grantInvalidator) Handle(_ context.Context, m *mq.Message) error {
	payload := h.payload()
	ev, err := decodeDomainEvent(m, h.eventType, payload)
	if err != nil {
		h.Reset()
		return err
	}
	// 资源授权只扩展设备可见性，不参与长期任务的授权快照。仍须先核对事件类型、租户和载荷。
	if p, ok := payload.(*iamv1.PermissionChangedPayload); ok &&
		p.GetReason() == iamv1.PermissionChangedPayload_REASON_RESOURCE_GRANT_CHANGED {
		return errIgnored
	}
	h.leases.mu.Lock()
	defer h.leases.mu.Unlock()
	delete(h.leases.active, ev.GetTenantId())
	return nil
}

func (h grantInvalidator) Reset() {
	h.leases.mu.Lock()
	defer h.leases.mu.Unlock()
	clear(h.leases.active)
}
