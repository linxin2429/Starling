package data

import (
	"context"
	"slices"
	"time"
	"uuid"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	notifyv1 "github.com/linxin2429/Starling/api/gen/go/iot/notify/v1"
	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	schedv1 "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
)

// Clients 只使用服务身份和受类型约束的内部契约，绝不转发用户令牌。
type Clients struct {
	MaxAge, DispatchTTL, RenewInterval time.Duration
	Clock                              clock.Clock
	Grants                             *iamclient.GrantLeases
	Product                            productclient.Resolver
	Device                             devicev1.InternalServiceClient
	Rule                               rulev1.InternalServiceClient
	Notify                             notifyv1.InternalServiceClient
	Scheduler                          schedv1.InternalServiceClient
}

func service(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(principal.WithToken(ctx, ""), timeout)
}

func uniquePermissions(values []string) []string {
	out := slices.Clone(values)
	slices.Sort(out)
	return slices.Compact(out)
}

func (c *Clients) windows() (time.Duration, time.Duration, time.Duration) {
	maxAge, ttl := c.MaxAge, c.DispatchTTL
	if maxAge <= 0 || maxAge > iamclient.GrantLifetime {
		maxAge = iamclient.GrantLifetime
	}
	if ttl <= 0 || ttl > iamclient.GrantTimeout {
		ttl = iamclient.GrantTimeout
	}
	renew := c.RenewInterval
	if renew <= 0 || renew > iamclient.GrantRefreshInterval {
		renew = iamclient.GrantRefreshInterval
	}
	return maxAge, ttl, renew
}

// Grant 每次强读主库。返回的租约只在当前调用有效，失效广播会立即废除在途授权。
func (c *Clients) Grant(ctx context.Context, q biz.GrantCheck) (biz.Scope, error) {
	item := &iamv1.GrantCheck{
		CheckId: 1, PrincipalType: commonv1.PrincipalType(q.Type), AuthorizerId: q.AuthorizerID,
		Purpose: iamv1.GrantPurpose_GRANT_PURPOSE_PERMISSIONS, RequiredPermissions: uniquePermissions(q.Permissions),
		AccessKeyRef: q.AccessKeyRef, AppRevision: q.AppRevision,
	}
	id := ""
	if g := q.Expected; g != nil {
		id = g.ID
		item.ExpectedEpochs = &iamv1.GrantEpochs{
			TenantEpoch: g.TenantEpoch, PrincipalEpoch: g.PrincipalEpoch, GrantEpoch: g.GrantEpoch,
		}
	}
	now := c.Clock.Now()
	b, lease, err := c.Grants.Check(ctx, &iamv1.BatchCheckGrantsRequest{
		TenantId: q.TenantID, Checks: []*iamv1.GrantCheck{item}, RequestId: uuid.NewV4().String(),
	})
	if err != nil {
		return biz.Scope{}, biz.ErrUnavailable.WithCause(err)
	}
	if !b.GetEnabled() || len(b.GetResults()) != 1 || !b.GetResults()[0].GetAllowed() {
		return biz.Scope{}, biz.ErrDenied
	}
	r := b.GetResults()[0]
	maxAge, ttl, renew := c.windows()
	until := now.Add(maxAge)
	if exp := r.GetExpireTime(); exp != nil && exp.AsTime().Before(until) {
		until = exp.AsTime()
	}
	dispatch := now.Add(ttl)
	if until.Before(dispatch) {
		dispatch = until
	}
	return biz.Scope{
		DataScope: principal.DataScope(r.GetScope()), OrgIDs: r.GetDepartmentIds(),
		OrgTreeVersion: b.GetOrgTreeVersion(),
		SubjectType:    q.Type, Current: func() bool { return c.Clock.Now().Before(until) && lease.Valid() },
		CanDispatch: func() bool { return c.Clock.Now().Before(dispatch) && lease.CanDispatch() },
		ValidUntil:  until, DispatchUntil: dispatch, RenewAfter: now.Add(renew),
		Grant: biz.Grant{
			ID: id, AuthorizerID: q.AuthorizerID, TenantEpoch: b.GetTenantEpoch(),
			PrincipalEpoch: r.GetPrincipalEpoch(),
			GrantEpoch:     b.GetGrantEpoch(), Permissions: item.GetRequiredPermissions(), UserVersion: r.GetUv(),
			PermissionVersion: b.GetPv(), OrgTreeVersion: b.GetOrgTreeVersion(),
		},
	}, nil
}

// VerifyUsers 按批检查受排班用户的有效性和告警读取授权，拒绝空或部分成功。
func (c *Clients) VerifyUsers(ctx context.Context, tenant string, ids []string) error {
	for chunk := range slices.Chunk(ids, 100) {
		checks := make([]*iamv1.GrantCheck, len(chunk))
		for i, id := range chunk {
			checks[i] = &iamv1.GrantCheck{
				CheckId: uint32(i + 1), PrincipalType: commonv1.PrincipalType(principal.TypeUser), AuthorizerId: id,
				Purpose:             iamv1.GrantPurpose_GRANT_PURPOSE_PERMISSIONS,
				RequiredPermissions: []string{"alarm:alarm:read"},
			}
		}
		batch, lease, err := c.Grants.Check(ctx, &iamv1.BatchCheckGrantsRequest{
			TenantId: tenant, Checks: checks, RequestId: uuid.NewV4().String(),
		})
		if err != nil {
			return biz.ErrUnavailable.WithCause(err)
		}
		if !batch.GetEnabled() || !lease.Valid() {
			return biz.ErrDenied
		}
	}
	return nil
}

func scopeRequest(tenant string, s biz.Scope) *devicev1.ResolveDeviceTargetsRequest {
	req := &devicev1.ResolveDeviceTargetsRequest{
		TenantId: tenant, PageSize: 1000, RequireCurrentScope: true,
		Scope: &devicev1.TargetScope{DataScope: iamv1.DataScope(s.DataScope), DepartmentIds: s.OrgIDs},
	}
	if s.DataScope == principal.ScopeSelf {
		req.Scope.Creator = s.SubjectType.String() + ":" + s.Grant.AuthorizerID
	}
	if s.DataScope == principal.ScopeOrgAndBelow {
		req.ExpectedOrgTreeVersion = s.OrgTreeVersion
	}
	return req
}

func (c *Clients) targets(ctx context.Context, req *devicev1.ResolveDeviceTargetsRequest,
	consume func(*devicev1.DeviceTarget) error,
) error {
	ctx, cancel := service(ctx, 4*time.Second)
	defer cancel()
	seen := map[string]bool{}
	for {
		res, err := c.Device.ResolveDeviceTargets(ctx, req)
		if err != nil {
			return err
		}
		for _, target := range res.GetTargets() {
			if !biz.IsID(target.GetDeviceId()) || !biz.IsID(target.GetProductId()) || target.Disabled == nil {
				return biz.ErrUnavailable
			}
			if err := consume(target); err != nil {
				return err
			}
		}
		token := res.GetNextPageToken()
		if token == "" {
			return nil
		}
		if seen[token] || len(res.GetTargets()) == 0 {
			return biz.ErrUnavailable
		}
		seen[token] = true
		req.PageToken = token
	}
}

// Visible 只允许显式设备集合的子集返回，同一组织树版本的分页全部成功才生效。
func (c *Clients) Visible(ctx context.Context, tenant string, s biz.Scope, ids []string) ([]string, error) {
	visible := make([]string, 0, len(ids))
	for chunk := range slices.Chunk(ids, 1000) {
		req := scopeRequest(tenant, s)
		list := &devicev1.DeviceIdList{DeviceIds: chunk}
		req.Target = &devicev1.ResolveDeviceTargetsRequest_DeviceIds{DeviceIds: list}
		eligible := make(map[string]bool, len(chunk))
		for _, id := range chunk {
			eligible[id] = true
		}
		err := c.targets(ctx, req, func(t *devicev1.DeviceTarget) error {
			id := t.GetDeviceId()
			if !eligible[id] {
				return biz.ErrUnavailable
			}
			delete(eligible, id)
			visible = append(visible, id)
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	if s.Current != nil && !s.Current() {
		return nil, biz.ErrUnavailable
	}
	return visible, nil
}
