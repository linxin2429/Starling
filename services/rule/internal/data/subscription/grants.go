package subscription

import (
	"context"
	"uuid"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/iamclient"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/subscription"
)

// Authority 复用规则服务已接入撤权广播的强复核租约。
type Authority struct{ Leases *iamclient.GrantLeases }

const purpose = iamv1.GrantPurpose_GRANT_PURPOSE_PERMISSIONS

// Check 在单租户边界同时核对授权、原代次、应用修订和密钥身份。
func (a Authority) Check(ctx context.Context, who biz.Actor, permissions []string) (biz.Permit, error) {
	item := &iamv1.GrantCheck{
		CheckId: 1, PrincipalType: commonv1.PrincipalType_PRINCIPAL_TYPE_USER,
		Purpose: purpose, AuthorizerId: who.ID, RequiredPermissions: permissions,
	}
	if who.App {
		item.PrincipalType = commonv1.PrincipalType_PRINCIPAL_TYPE_APP
		item.AccessKeyRef, item.AppRevision = who.KeyRef, who.AppRevision
	}
	ep := who.Epochs
	if ep != (biz.Epochs{}) {
		if !ep.Valid() {
			return biz.Permit{}, biz.ErrDenied
		}
		item.ExpectedEpochs = &iamv1.GrantEpochs{
			TenantEpoch:    ep.Tenant,
			PrincipalEpoch: ep.Principal, GrantEpoch: ep.Grant,
		}
	}
	res, lease, err := a.Leases.Check(ctx, &iamv1.BatchCheckGrantsRequest{
		TenantId: who.Tenant, RequestId: uuid.NewV4().String(), Checks: []*iamv1.GrantCheck{item},
	})
	if err != nil {
		return biz.Permit{}, biz.ErrUnavailable.WithCause(err)
	}
	return checked(who, res, lease)
}

func checked(who biz.Actor, res *iamv1.BatchCheckGrantsResponse, lease biz.LeaseCheck) (biz.Permit, error) {
	if res.GetTenantId() != who.Tenant || len(res.GetResults()) != 1 {
		return biz.Permit{}, biz.ErrUnavailable
	}
	r := res.GetResults()[0]
	if r.GetCheckId() != 1 || r.GetPurpose() != purpose {
		return biz.Permit{}, biz.ErrUnavailable
	}
	if !res.GetEnabled() || !r.GetAllowed() || r.GetScope() != iamv1.DataScope_DATA_SCOPE_ALL ||
		(who.App && r.GetAppRevision() != who.AppRevision) {
		return biz.Permit{}, biz.ErrDenied
	}
	current := biz.Epochs{Tenant: res.GetTenantEpoch(), Principal: r.GetPrincipalEpoch(), Grant: res.GetGrantEpoch()}
	if !current.Valid() || !lease.CanDispatch() {
		return biz.Permit{}, biz.ErrUnavailable
	}
	if who.Epochs != (biz.Epochs{}) && who.Epochs != current {
		return biz.Permit{}, biz.ErrDenied
	}
	who.Epochs = current
	p := biz.Permit{Actor: who, Check: lease}
	if exp := r.GetExpireTime(); exp != nil {
		p.Expires = exp.AsTime().UTC()
	}
	return p, nil
}

// Lookup 仅向规则编译器提供已启用且修订精确匹配的输入契约。
func (s *Store) Lookup(ctx context.Context, tenantID, targetID string, revision int64) (ruleengine.Target, error) {
	key := biz.Key{Tenant: tenantID, Subscription: targetID}
	st, err := s.Get(ctx, biz.Query{Key: key, Method: "get"})
	if err != nil {
		return ruleengine.Target{}, err
	}
	if !st.Sub.Enabled || !st.Sub.Owner.Epochs.Valid() {
		return ruleengine.Target{}, biz.ErrDisabled
	}
	if st.Sub.Revision != revision || revision <= 0 {
		return ruleengine.Target{}, biz.ErrConflict
	}
	if _, ok := s.Quotas[tenantID]; !ok {
		return ruleengine.Target{}, biz.ErrQuota
	}
	types := map[string]ruleengine.Type{
		"INT64": ruleengine.Int, "DOUBLE": ruleengine.Double, "BOOL": ruleengine.Bool,
		"STRING": ruleengine.Text,
	}
	inputs := map[string]ruleengine.Field{}
	paths := make(map[string]string, len(st.Sub.Fields))
	optional := map[string]bool{}
	for _, f := range st.Sub.Fields {
		if types[f.Type] == "" {
			return ruleengine.Target{}, biz.ErrInvalid
		}
		paths[f.OutputName] = f.SourcePath
		if f.SkipMissing {
			optional[f.OutputName] = true
		}
		inputs[f.OutputName] = ruleengine.Field{Type: types[f.Type], Unit: f.Unit}
	}
	return ruleengine.Target{
		Revision: revision, Inputs: inputs, Projection: paths, OptionalInputs: optional, CanComplete: true,
	}, nil
}
