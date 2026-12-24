// Package management 为会话管理提供受数据范围约束的设备解析、会话读取、请求去重与同步审计。
package management

import (
	"context"

	"github.com/google/uuid"
	"google.golang.org/grpc/metadata"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/authz"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/protocol/identity"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/biz/admin"
)

// Targets 每次查询都重新核实设备是否可见，只有产品配置走缓存。
type Targets struct {
	Device   devicev1.InternalServiceClient
	Products *productclient.Cache
}

// Resolve 用 connector 的服务令牌访问内部服务，原主体只用于生成设备检索的数据范围。
func (t Targets) Resolve(ctx context.Context, id uuid.UUID) (biz.Device, error) {
	tenant, scope, err := callerScope(ctx)
	if err != nil {
		return biz.Device{}, err
	}
	if md, ok := metadata.FromOutgoingContext(ctx); ok {
		md.Delete(grpcx.HeaderPrincipal)
		ctx = metadata.NewOutgoingContext(ctx, md)
	}
	ctx = principal.WithToken(ctx, "")
	resp, err := t.Device.ResolveDeviceTargets(ctx, &devicev1.ResolveDeviceTargetsRequest{
		TenantId: tenant.String(), Scope: scope, PageSize: 1,
		Target: &devicev1.ResolveDeviceTargetsRequest_DeviceIds{
			DeviceIds: &devicev1.DeviceIdList{DeviceIds: []string{id.String()}},
		},
	})
	if err != nil {
		if errorx.IsReason(err, errorx.ReasonRateLimited) {
			return biz.Device{}, err
		}
		return biz.Device{}, admin.ErrUnavailable.WithCause(err)
	}
	return t.device(ctx, tenant, id, resp)
}

func (t Targets) device(ctx context.Context, tenant, id uuid.UUID, resp *devicev1.ResolveDeviceTargetsResponse,
) (biz.Device, error) {
	targets := resp.GetTargets()
	if len(targets) == 0 {
		return biz.Device{}, admin.ErrDeviceSessionNotFound
	}
	if len(targets) != 1 || targets[0].GetDeviceId() != id.String() || resp.GetNextPageToken() != "" {
		return biz.Device{}, admin.ErrUnavailable
	}
	target := targets[0]
	product, err := uuid.Parse(target.GetProductId())
	if err != nil || product == uuid.Nil || identity.ValidateDeviceName(target.GetDeviceName()) != nil {
		return biz.Device{}, admin.ErrUnavailable
	}
	cfg, err := t.Products.Config(ctx, productclient.ByID(tenant, product))
	if err != nil {
		return biz.Device{}, admin.ErrUnavailable.WithCause(err)
	}
	if cfg.GetTenantId() != tenant.String() || cfg.GetProductId() != product.String() ||
		identity.ValidateProductKey(cfg.GetProductKey()) != nil {
		return biz.Device{}, admin.ErrUnavailable
	}
	return biz.Device{
		Key:      biz.Key{ProductKey: cfg.GetProductKey(), DeviceName: target.GetDeviceName()},
		DeviceID: id, TenantID: tenant, ProductID: product,
	}, nil
}

func callerScope(ctx context.Context) (uuid.UUID, *devicev1.TargetScope, error) {
	p, ok := principal.From(ctx)
	if !ok {
		return uuid.Nil, nil, errorx.Unauthenticated(errorx.ReasonUnauthenticated, "缺少会话管理主体")
	}
	if p.Type != principal.TypeUser && p.Type != principal.TypeApp {
		return uuid.Nil, nil, errorx.PermissionDenied(errorx.ReasonPermissionDenied, "会话管理只允许用户和应用")
	}
	f, err := authz.NewScopeFilter(p)
	if err != nil {
		return uuid.Nil, nil, err
	}
	tenant, err := uuid.Parse(f.TenantID)
	if err != nil || tenant == uuid.Nil {
		return uuid.Nil, nil, errorx.PermissionDenied(errorx.ReasonPermissionDenied, "缺少有效的租户上下文")
	}
	if f.MatchesNothing() {
		return uuid.Nil, nil, admin.ErrDeviceSessionNotFound
	}
	scope := &devicev1.TargetScope{
		DataScope: iamv1.DataScope(p.DataScope), DepartmentIds: f.OrgIDs, Creator: f.CreatorID,
	}
	if f.Unrestricted {
		scope.DataScope = iamv1.DataScope_DATA_SCOPE_ALL
	}
	return tenant, scope, nil
}
