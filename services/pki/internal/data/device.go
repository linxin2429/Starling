// Package data 实现 PKI 设备身份核实、PostgreSQL 仓储、证书签名和审计。
package data

import (
	"context"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/pki/internal/biz"
)

type devices struct {
	client  devicev1.InternalServiceClient
	timeout time.Duration
}

var _ biz.Devices = (*devices)(nil)

// NewDevices 创建只使用 pki 服务身份的 device 客户端。
func NewDevices(client devicev1.InternalServiceClient, timeout time.Duration) biz.Devices {
	return &devices{client: client, timeout: timeout}
}

// Resolve 明确清除上游令牌，由 grpcx 签发 pki 服务令牌。范围来自已认证的调用者。
func (d *devices) Resolve(ctx context.Context, a biz.Caller, t biz.Target) (biz.Identity, error) {
	ctx, cancel := context.WithTimeout(principal.WithToken(ctx, ""), d.timeout)
	defer cancel()
	r, err := d.client.ResolveDeviceIdentity(ctx, &devicev1.ResolveDeviceIdentityRequest{
		TenantId: a.TenantID.String(), ProductKey: t.ProductKey, DeviceName: t.DeviceName,
		Scope: &devicev1.TargetScope{DataScope: iamv1.DataScope(a.Scope), DepartmentIds: a.OrgIDs, Creator: a.Creator},
	})
	if err != nil {
		if status.Code(err) == codes.NotFound || errorx.IsCode(err, errorx.CodeNotFound) {
			return biz.Identity{}, biz.ErrDeviceNotFound
		}
		return biz.Identity{}, biz.ErrUnavailable.WithCause(err)
	}
	id, err := uuid.Parse(r.GetDeviceId())
	if err != nil || id == uuid.Nil {
		return biz.Identity{}, biz.ErrUnavailable
	}
	return biz.Identity{ID: id, Disabled: r.GetDisabled()}, nil
}
