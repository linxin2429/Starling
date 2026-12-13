package biz

import (
	"context"
	"errors"

	"github.com/google/uuid"
)

// InternalIdentityDeps 是设备身份的依赖。
type InternalIdentityDeps struct {
	// Tx 为内部池的事务入口（点查询，第 12 节）；Repo 绑定内部池。
	Tx       Transactor
	Products ProductCatalog
	Scope    ScopeResolver
	Repo     IdentityRepo
}

// InternalIdentityUsecase 实现 InternalService.ResolveDeviceIdentity（第 6.12 节）。
type InternalIdentityUsecase struct{ d InternalIdentityDeps }

// NewInternalIdentityUsecase 创建设备身份用例。
func NewInternalIdentityUsecase(d InternalIdentityDeps) *InternalIdentityUsecase {
	return &InternalIdentityUsecase{d: d}
}

// IdentityInput 是设备身份查询的输入。
type IdentityInput struct {
	// TenantID 为证书申请所属的租户（请求参数）。
	TenantID uuid.UUID
	// ProductKey 与 DeviceName 取自证书 CN。
	ProductKey string
	DeviceName string
	// Scope 为签发发起者的数据范围快照。
	Scope ScopeSnapshot
}

// DeviceIdentity 是设备身份（不含密钥）。
type DeviceIdentity struct {
	ProductID uuid.UUID
	DeviceID  uuid.UUID
	// Disabled 为 true 表示设备已禁用（是否签发由 pki 决定）。
	Disabled bool
}

// Resolve 核对 (productKey, deviceName) 对应的设备存在、属于该租户并在范围快照内，返回其身份。本人范围缺少发起者返回
// INVALID_ARGUMENT；产品不存在、属于他租户、设备不存在、已删除、有墓碑或不在范围内一律返回 DEVICE_NOT_FOUND。范围快照在事务
// 之外展开（「本部门及下级」经 iam），设备在该租户的内部池只读事务内读取。
func (uc *InternalIdentityUsecase) Resolve(ctx context.Context, in IdentityInput) (*DeviceIdentity, error) {
	scope, err := in.Scope.Filter(in.TenantID)
	if err != nil {
		return nil, err
	}
	notFound := DeviceByNameNotFound(in.ProductKey, in.DeviceName)
	product, err := uc.d.Products.ProductByKey(ctx, in.ProductKey)
	if errors.Is(err, ErrProductNotInCatalog) {
		return nil, notFound
	}
	if err != nil {
		return nil, err
	}
	if product.TenantID != in.TenantID {
		return nil, notFound
	}
	if scope, err = uc.d.Scope.Resolve(ctx, scope); err != nil {
		return nil, err
	}
	var (
		rec   IdentityRecord
		found bool
	)
	err = uc.d.Tx.InReadOnly(ctx, in.TenantID, func(ctx context.Context) error {
		var err error
		rec, found, err = uc.d.Repo.GetIdentity(ctx, in.TenantID, product.ID, in.DeviceName)
		return err
	})
	if err != nil {
		return nil, err
	}
	if !found || !Visible(scope, rec.Owner) {
		return nil, notFound
	}
	return &DeviceIdentity{ProductID: rec.ProductID, DeviceID: rec.DeviceID, Disabled: !rec.Enabled}, nil
}
