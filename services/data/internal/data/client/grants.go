package client

import (
	"context"
	"slices"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/grant"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

// GrantClient 由 iamclient 实现，在客户端统一检查批次、代次和凭据的完整性。
type GrantClient interface {
	BatchCheckGrants(ctx context.Context, in *iamv1.BatchCheckGrantsRequest) (*iamv1.BatchCheckGrantsResponse,
		error)
}

// Grants 永远向 IAM 发送本服务身份。上游令牌既不传递也不持久化。
type Grants struct {
	Client GrantClient
	Leases *iamclient.GrantLeases
}

// Check 将一次具体权限列表绑定到响应中的同一主体和当前范围。
func (c Grants) Check(ctx context.Context, g grant.Snapshot) (grant.Snapshot, error) {
	check := &iamv1.GrantCheck{
		CheckId: 1, PrincipalType: commonv1.PrincipalType(g.Type), AuthorizerId: g.ID.String(),
		Purpose: iamv1.GrantPurpose_GRANT_PURPOSE_PERMISSIONS, RequiredPermissions: g.Permissions,
		AccessKeyRef: g.AccessKeyRef, AppRevision: g.AppRevision,
	}
	if g.Epochs != (grant.Epochs{}) {
		check.ExpectedEpochs = &iamv1.GrantEpochs{
			TenantEpoch: g.Epochs.Tenant, PrincipalEpoch: g.Epochs.Principal,
			GrantEpoch: g.Epochs.Grant,
		}
	}
	req := &iamv1.BatchCheckGrantsRequest{TenantId: g.TenantID.String(), Checks: []*iamv1.GrantCheck{check}}
	var r *iamv1.BatchCheckGrantsResponse
	var err error
	ctx = principal.WithToken(ctx, "")
	if c.Leases != nil {
		var lease iamclient.GrantLease
		r, lease, err = c.Leases.Check(ctx, req)
		g.CanDispatch = lease.CanDispatch
	} else {
		r, err = c.Client.BatchCheckGrants(ctx, req)
	}
	if err != nil || r.GetTenantId() != req.TenantId || len(r.GetResults()) != 1 {
		return grant.Snapshot{}, biz.ErrUnavailable.WithCause(err)
	}
	x := r.Results[0]
	if x.GetCheckId() != 1 || x.GetPurpose() != check.Purpose {
		return grant.Snapshot{}, biz.ErrUnavailable
	}
	if !r.Enabled || !x.Allowed {
		return grant.Snapshot{}, biz.ErrPermissionDenied
	}
	g.Scope = query.Scope{
		DataScope: principal.DataScope(x.Scope), DepartmentIDs: slices.Clone(x.DepartmentIds),
		RequireCurrent: true, OrgTreeVersion: r.OrgTreeVersion,
	}
	if g.Scope.DataScope == principal.ScopeSelf {
		g.Scope.Creator = g.Creator()
	}
	g.Epochs = grant.Epochs{Tenant: r.TenantEpoch, Principal: x.PrincipalEpoch, Grant: r.GrantEpoch}
	g.UV, g.PV, g.AppRevision = x.Uv, r.Pv, x.AppRevision
	return g, nil
}
