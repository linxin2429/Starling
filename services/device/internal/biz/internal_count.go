package biz

import (
	"context"

	"github.com/google/uuid"
)

// InternalCountDeps 是计数接口的依赖。
type InternalCountDeps struct {
	// Tx 为内部池的事务入口（点查询，与北向查询、消费者隔离，第 12 节）；Counter 绑定内部池。
	Tx      Transactor
	Counter ProductDeviceCounter
}

// InternalCountUsecase 实现 InternalService.CountProductDevices（第 6.5 节、P-N-1）。
type InternalCountUsecase struct{ d InternalCountDeps }

// NewInternalCountUsecase 创建计数用例。
func NewInternalCountUsecase(d InternalCountDeps) *InternalCountUsecase {
	return &InternalCountUsecase{d: d}
}

// CountProductDevices 返回租户 tenantID 内产品 productID 下未删除的设备数（含墓碑产品下保留的设备）；产品不存在或已删除
// 时为 0，不报错。租户来自请求参数（服务令牌不带租户），只在该租户的只读事务内读取。
func (uc *InternalCountUsecase) CountProductDevices(ctx context.Context, tenantID, productID uuid.UUID,
) (int64, error) {
	var n int64
	err := uc.d.Tx.InReadOnly(ctx, tenantID, func(ctx context.Context) error {
		var err error
		n, err = uc.d.Counter.CountProductDevices(ctx, tenantID, productID)
		return err
	})
	if err != nil {
		return 0, err
	}
	return n, nil
}
