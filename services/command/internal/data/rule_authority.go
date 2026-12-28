package data

import (
	"context"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

// RuleAuthority 使用独立的服务令牌强读设备、规则意图与 IAM，禁止沿用入站令牌。
type RuleAuthority struct {
	devices devicev1.InternalServiceClient
	rules   rulev1.InternalServiceClient
	leases  *iamclient.GrantLeases
}

// NewRuleAuthority 绑定主库强读端口和 IAM 撤权广播代次。
func NewRuleAuthority(devices devicev1.InternalServiceClient, rules rulev1.InternalServiceClient,
	leases *iamclient.GrantLeases,
) *RuleAuthority {
	return &RuleAuthority{devices: devices, rules: rules, leases: leases}
}

// Target 直接核对单个设备。旧版记录缺失启用证据或创建时间时禁止控制。
func (a *RuleAuthority) Target(ctx context.Context, k biz.Key) (biz.Device, error) {
	ctx, cancel := context.WithTimeout(principal.WithToken(ctx, ""), time.Second)
	defer cancel()
	res, err := a.devices.ResolveDeviceTargets(ctx, &devicev1.ResolveDeviceTargetsRequest{
		TenantId: k.TenantID.String(), Scope: &devicev1.TargetScope{DataScope: iamv1.DataScope_DATA_SCOPE_ALL},
		PageSize: 1, RequireCurrentScope: true,
		Target: &devicev1.ResolveDeviceTargetsRequest_DeviceIds{
			DeviceIds: &devicev1.DeviceIdList{DeviceIds: []string{k.ID.String()}},
		},
	})
	if err != nil {
		return biz.Device{}, authorityError(err)
	}
	if len(res.GetTargets()) == 0 || res.GetExcludedCount() != 0 {
		return biz.Device{}, biz.ErrRuleRevoked
	}
	t := res.GetTargets()[0]
	product, err := idgen.Parse(t.GetProductId())
	if len(res.GetTargets()) != 1 || res.GetNextPageToken() != "" || t.GetDeviceId() != k.ID.String() ||
		err != nil || product == uuid.Nil || t.GetDeviceName() == "" ||
		t.Disabled == nil || t.GetCreateTime().CheckValid() != nil {
		return biz.Device{}, biz.ErrUnavailable
	}
	if t.GetDisabled() {
		return biz.Device{}, biz.ErrRuleRevoked
	}
	return biz.Device{ProductID: product, Name: t.GetDeviceName()}, nil
}

func authorityError(err error) error {
	if errorx.IsCode(err, errorx.CodeNotFound) || errorx.IsCode(err, errorx.CodePermissionDenied) {
		return biz.ErrRuleRevoked
	}
	return biz.ErrUnavailable.WithCause(err)
}

func commandGrant(g *biz.RuleGrant) *commandv1.RuleCommandGrant {
	return &commandv1.RuleCommandGrant{
		AuthorizerId: g.AuthorizerID.String(),
		TenantEpoch:  g.TenantEpoch, PrincipalEpoch: g.PrincipalEpoch, GrantEpoch: g.GrantEpoch,
		RequiredPermissions: g.RequiredPermissions, MembershipDigest: g.MembershipDigest[:],
		TargetPolicyRevision: g.TargetPolicyRevision, TargetPolicyDigest: g.TargetPolicyDigest[:],
		ProductId: g.ProductID.String(), ModelVersion: g.ModelVersion, ScriptVersion: g.ScriptVersion,
	}
}

func regressed(current, expected int64) bool { return current > 0 && current < expected }

// Permit 先匹配 rule 的已提交意图，再按原授权三代次复核具体控制权限。任一检查失效都不可延长许可。
func (a *RuleAuthority) Permit(ctx context.Context, c biz.Command) (biz.DispatchPermit, error) {
	ctx = principal.WithToken(ctx, "")
	r := c.Rule
	res, err := a.rules.AuthorizeCommandDispatch(ctx, &rulev1.AuthorizeCommandDispatchRequest{
		TenantId: c.TenantID.String(), ActionId: r.ActionID.String(), VersionId: r.VersionID.String(),
		DeviceId: c.DeviceID.String(), RequestHash: r.RequestHash[:],
	})
	if err != nil {
		return biz.DispatchPermit{}, authorityError(err)
	}
	if regressed(res.GetTenantEpoch(), r.Grant.TenantEpoch) ||
		regressed(res.GetGrant().GetTenantEpoch(), r.Grant.TenantEpoch) ||
		regressed(res.GetGrant().GetPrincipalEpoch(), r.Grant.PrincipalEpoch) ||
		regressed(res.GetGrant().GetGrantEpoch(), r.Grant.GrantEpoch) {
		return biz.DispatchPermit{}, biz.ErrEpochRegression
	}
	if !res.GetAllowed() || res.GetTenantEpoch() != r.Grant.TenantEpoch ||
		!proto.Equal(res.GetGrant(), commandGrant(&r.Grant)) {
		return biz.DispatchPermit{}, biz.ErrRuleRevoked
	}
	if res.GetValidUntil().CheckValid() != nil {
		return biz.DispatchPermit{}, biz.ErrUnavailable
	}
	lease, err := a.checkIAM(ctx, c)
	if err != nil {
		return biz.DispatchPermit{}, err
	}
	return biz.DispatchPermit{Until: res.GetValidUntil().AsTime(), CanDispatch: lease.CanDispatch}, nil
}

func (a *RuleAuthority) checkIAM(ctx context.Context, c biz.Command) (iamclient.GrantLease, error) {
	g := c.Rule.Grant
	request := &iamv1.BatchCheckGrantsRequest{TenantId: c.TenantID.String(), Checks: []*iamv1.GrantCheck{{
		CheckId: 1, PrincipalType: commonv1.PrincipalType_PRINCIPAL_TYPE_USER, AuthorizerId: g.AuthorizerID.String(),
		Purpose: iamv1.GrantPurpose_GRANT_PURPOSE_PERMISSIONS, RequiredPermissions: c.ControlPermissions(),
		ExpectedEpochs: &iamv1.GrantEpochs{
			TenantEpoch: g.TenantEpoch, PrincipalEpoch: g.PrincipalEpoch, GrantEpoch: g.GrantEpoch,
		},
	}}}
	res, lease, err := a.leases.Check(ctx, request)
	if err != nil {
		return iamclient.GrantLease{}, authorityError(err)
	}
	// GrantLeases.Check 已检查请求顺序、项数、非零版本和权限用途。
	item := res.GetResults()[0]
	if regressed(res.GetTenantEpoch(), g.TenantEpoch) || regressed(res.GetGrantEpoch(), g.GrantEpoch) ||
		regressed(item.GetPrincipalEpoch(), g.PrincipalEpoch) {
		return iamclient.GrantLease{}, biz.ErrEpochRegression
	}
	if !res.GetEnabled() || !item.GetAllowed() || item.GetScope() != iamv1.DataScope_DATA_SCOPE_ALL {
		return iamclient.GrantLease{}, biz.ErrRuleRevoked
	}
	return lease, nil
}
