package biz

import (
	"context"
	"errors"

	"github.com/google/uuid"
)

// InternalAuthDeps 是认证上下文的依赖。
type InternalAuthDeps struct {
	// Tx 为内部池的事务入口（点查询，与北向查询、消费者隔离，第 12 节）；Repo 绑定内部池。
	Tx       Transactor
	Products ProductCatalog
	Repo     AuthContextRepo
	Topology TopologyReader
	Secrets  DeviceSecrets
	Metrics  AuthContextMetrics
}

// InternalAuthUsecase 实现 InternalService.ResolveDeviceAuthContext（第 6.7 节、ADR-0035）。
type InternalAuthUsecase struct{ d InternalAuthDeps }

// NewInternalAuthUsecase 创建认证上下文用例。
func NewInternalAuthUsecase(d InternalAuthDeps) *InternalAuthUsecase {
	return &InternalAuthUsecase{d: d}
}

// AuthContext 是设备的认证上下文（含明文 deviceSecret，只返回给 connector）。
type AuthContext struct {
	TenantID  uuid.UUID
	ProductID uuid.UUID
	DeviceID  uuid.UUID
	GatewayID uuid.UUID
	// Secret 为 deviceSecret 明文。
	Secret string
	// Disabled 为 true 表示设备已禁用（connector 在签名通过后拒绝）。
	Disabled           bool
	Revision           int64
	CredentialRevision int64
}

// DeviceByNameNotFound 返回按 (productKey, deviceName) 查询时的 DEVICE_NOT_FOUND（metadata product_key、device_name）：
// 设备不存在、已删除、产品不存在、属于他租户、有墓碑或不在范围内都返回它，调用方无法区分（避免枚举设备）。
func DeviceByNameNotFound(productKey, deviceName string) error {
	return ErrDeviceNotFound.WithMetadata("product_key", productKey, "device_name", deviceName)
}

// Resolve 返回 (productKey, deviceName) 的认证上下文：经产品目录（缓存）按 productKey 定位租户与产品，在该租户的只读事务内
// 读取未删除、产品无墓碑的设备与密文，事务外解密（失败返回 UNAVAILABLE）。禁用的设备照常返回（Disabled 为 true）。
// 产品目录的其他错误（product 不可用等）原样返回，不当作设备不存在。
func (uc *InternalAuthUsecase) Resolve(ctx context.Context, productKey, deviceName string) (*AuthContext, error) {
	product, err := uc.d.Products.ProductByKey(ctx, productKey)
	if errors.Is(err, ErrProductNotInCatalog) {
		uc.d.Metrics.AuthContextLookup(false)
		return nil, DeviceByNameNotFound(productKey, deviceName)
	}
	if err != nil {
		return nil, err
	}
	var (
		rec   AuthRecord
		found bool
	)
	err = uc.d.Tx.InReadOnly(ctx, product.TenantID, func(ctx context.Context) error {
		var err error
		rec, found, err = uc.d.Repo.GetAuthRecord(ctx, product.TenantID, product.ID, deviceName)
		return err
	})
	if err != nil {
		return nil, err
	}
	if !found {
		uc.d.Metrics.AuthContextLookup(false)
		return nil, DeviceByNameNotFound(productKey, deviceName)
	}
	secret, err := uc.d.Secrets.Open(ctx, product.TenantID, rec.DeviceID, rec.Sealed)
	if err != nil {
		return nil, ErrUnavailable.WithCause(err)
	}
	uc.d.Metrics.AuthContextLookup(true)
	return &AuthContext{
		TenantID: product.TenantID, ProductID: rec.ProductID, DeviceID: rec.DeviceID, Secret: secret,
		GatewayID: rec.GatewayID,
		Disabled:  !rec.Enabled, Revision: rec.Revision, CredentialRevision: rec.CredentialRevision,
	}, nil
}
