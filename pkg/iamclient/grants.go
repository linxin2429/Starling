package iamclient

import (
	"context"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"
	"uuid"

	"buf.build/go/protovalidate"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
)

// GrantTimeout 为强复核到实际开始派发的总时限，包含 IAM 调用本身。
const GrantTimeout = time.Second

// BatchCheckGrants 以本服务身份强读授权并核对响应结构、位置、权限用途和原代次。
// 完整但拒绝的项仍按原序返回。调用方还须检查 Enabled、逐项 Allowed 和本业务要求的数据范围。
// 不缓存结果，不能把一次响应中的新代次覆盖进待派发的旧授权。
func (c *Client) BatchCheckGrants(ctx context.Context, req *iamv1.BatchCheckGrantsRequest,
) (*iamv1.BatchCheckGrantsResponse, error) {
	ctx, cancel := context.WithTimeout(asService(ctx), GrantTimeout)
	defer cancel()
	if req == nil || protovalidate.Validate(req) != nil || !uniqueCheckIDs(req.GetChecks()) {
		return nil, errorx.InvalidField("checks", "授权复核请求无效")
	}
	tenant, start := req.GetTenantId(), c.clk.Now()
	if c.grants.wait(tenant, start) {
		return nil, errorx.ResourceExhausted(errorx.ReasonRateLimited, "授权复核暂时繁忙")
	}
	resp, err := c.rpc.BatchCheckGrants(ctx, req)
	if err != nil {
		if errorx.CodeOf(grpcx.FromError(err)) == errorx.CodeResourceExhausted {
			c.grants.pause(tenant, c.clk.Now())
		}
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if !validGrantBatch(req, resp, c.clk.Now()) {
		return nil, errorx.Unavailable(errorx.ReasonUnavailable, "授权复核响应不完整或不一致")
	}
	c.grants.resume(tenant, start)
	return resp, nil
}

// 过载只影响被拒绝的租户，同一批并发拒绝仅推进一次退避。调用方收到限流后自行择时重试，
// 不占用 1 秒内的派发预算等待重试，也不缓存授权结论。
type grantBackoff struct {
	mu    sync.Mutex
	busy  map[string]grantDelay
	sweep time.Time
}

type grantDelay struct {
	delay time.Duration
	until time.Time
}

func (g *grantBackoff) wait(tenant string, now time.Time) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return now.Before(g.busy[tenant].until)
}

func (g *grantBackoff) pause(tenant string, now time.Time) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.busy == nil {
		g.busy = make(map[string]grantDelay)
	}
	if !now.Before(g.sweep) {
		maps.DeleteFunc(g.busy, func(_ string, v grantDelay) bool {
			return now.Sub(v.until) >= GrantLifetime
		})
		g.sweep = now.Add(GrantLifetime)
	}
	prev := g.busy[tenant]
	if now.Before(prev.until) {
		return
	}
	next := min(GrantTimeout, max(100*time.Millisecond, 2*prev.delay))
	g.busy[tenant] = grantDelay{delay: next, until: now.Add(next)}
}

func (g *grantBackoff) resume(tenant string, start time.Time) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if !start.Before(g.busy[tenant].until) {
		delete(g.busy, tenant)
	}
}

func uniqueCheckIDs(checks []*iamv1.GrantCheck) bool {
	seen := make(map[uint32]struct{}, len(checks))
	for _, check := range checks {
		id := check.GetCheckId()
		if _, ok := seen[id]; ok || id == 0 {
			return false
		}
		seen[id] = struct{}{}
	}
	return true
}

type grantIdentity struct {
	kind commonv1.PrincipalType
	id   string
}

func identityOf(c *iamv1.GrantCheck) grantIdentity {
	return grantIdentity{c.GetPrincipalType(), strings.ToLower(c.GetAuthorizerId())}
}

func validGrantBatch(req *iamv1.BatchCheckGrantsRequest, r *iamv1.BatchCheckGrantsResponse, now time.Time) bool {
	if !validSnapshot(req.GetTenantId(), r) || len(r.GetResults()) != len(req.GetChecks()) {
		return false
	}
	seen := make(map[grantIdentity]*iamv1.GrantResult)
	for i, check := range req.GetChecks() {
		out := r.GetResults()[i]
		if out.GetCheckId() != check.GetCheckId() || out.GetPurpose() != check.GetPurpose() {
			return false
		}
		if !out.GetAllowed() {
			if out.GetScope() != iamv1.DataScope_DATA_SCOPE_UNSPECIFIED || len(out.GetDepartmentIds()) != 0 {
				return false
			}
			continue
		}
		key := identityOf(check)
		if !r.GetEnabled() || !validGrant(check, out, r, now) || !consistentSubject(seen[key], out) {
			return false
		}
		seen[key] = out
	}
	return true
}

// 同一主体超过 64 个权限码可拆为本批多项。每项独立审批，各获准项必须来自同一主体快照。
// 同一个应用可以用不同密钥分别请求，有效期按密钥单独检查。
func consistentSubject(first, item *iamv1.GrantResult) bool {
	return first == nil || first.GetPrincipalEpoch() == item.GetPrincipalEpoch() &&
		first.GetUv() == item.GetUv() && first.GetAppRevision() == item.GetAppRevision() &&
		first.GetScope() == item.GetScope() && slices.Equal(first.GetDepartmentIds(), item.GetDepartmentIds())
}

func validSnapshot(tenant string, r *iamv1.BatchCheckGrantsResponse) bool {
	return r.GetTenantId() == tenant && r.GetTenantEpoch() > 0 && r.GetGrantEpoch() > 0 &&
		r.GetTenantRevision() > 0 && r.GetPv() > 0 && r.GetOrgTreeVersion() > 0 &&
		r.GetCheckTime().CheckValid() == nil
}

func validGrant(in *iamv1.GrantCheck, out *iamv1.GrantResult, batch *iamv1.BatchCheckGrantsResponse,
	now time.Time,
) bool {
	if out.GetPrincipalEpoch() <= 0 || out.GetUv() <= 0 || !validScope(out) {
		return false
	}
	if e := in.GetExpectedEpochs(); e != nil && (e.GetTenantEpoch() != batch.GetTenantEpoch() ||
		e.GetGrantEpoch() != batch.GetGrantEpoch() || e.GetPrincipalEpoch() != out.GetPrincipalEpoch()) {
		return false
	}
	if in.GetPurpose() == iamv1.GrantPurpose_GRANT_PURPOSE_SELF_ADDRESS_VERIFY &&
		out.GetScope() != iamv1.DataScope_DATA_SCOPE_SELF {
		return false
	}
	return validCredential(in, out, now, batch.GetCheckTime().AsTime())
}

func validCredential(in *iamv1.GrantCheck, out *iamv1.GrantResult, now, checked time.Time) bool {
	if in.GetPrincipalType() != commonv1.PrincipalType_PRINCIPAL_TYPE_APP {
		return out.GetAppRevision() == 0 && out.GetExpireTime() == nil
	}
	if out.GetAppRevision() != in.GetAppRevision() {
		return false
	}
	exp := out.GetExpireTime()
	return exp == nil || exp.CheckValid() == nil && exp.AsTime().After(now) && exp.AsTime().After(checked)
}

func validScope(out *iamv1.GrantResult) bool {
	ids := out.GetDepartmentIds()
	switch out.GetScope() {
	case iamv1.DataScope_DATA_SCOPE_ALL, iamv1.DataScope_DATA_SCOPE_SELF:
		return len(ids) == 0
	case iamv1.DataScope_DATA_SCOPE_DEPARTMENT, iamv1.DataScope_DATA_SCOPE_DEPARTMENT_AND_BELOW,
		iamv1.DataScope_DATA_SCOPE_CUSTOM:
		if len(ids) > 50 {
			return false
		}
		seen := make(map[uuid.UUID]struct{}, len(ids))
		for _, raw := range ids {
			id, err := uuid.Parse(raw)
			if _, ok := seen[id]; ok || err != nil || id == uuid.Nil() || id.String() != raw {
				return false
			}
			seen[id] = struct{}{}
		}
		return true
	default:
		return false
	}
}
