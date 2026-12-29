package biz

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/protocol/identity"
)

// 产品删除处理（device-dom-product，设计第 6.5、7.3 节，P-N-2）：先绕过缓存向 product 核实产品确已不存在，再写入不可撤销的
// 产品墓碑（之后建设备、导入在 FOR SHARE 时看到墓碑即拒绝），只删除删除前竞态窗口内创建的设备；窗口之前的存量设备保留并
// 计数告警。幂等以状态实现、不用 inbox：墓碑只写一次（产品删除时间取第一次处理的值），删除只作用于未删除的窗口内设备。

const (
	// ProductDeleteWindow 是竞态窗口：创建时间晚于「产品删除时间减去它」的设备被删除（容忍 product 与 device 的时钟偏差
	// 与删除前计数到删除提交之间的间隔）。
	ProductDeleteWindow = 5 * time.Minute
	// ProductDeleteMaxAge 是产品删除时间的下界：ce-time 不早于处理时间减去它（伪造很早的 ce-time 至多把窗口扩大到最近
	// 24 小时；合法事件迟于它处理时窗口变小，窗口外的设备按保留设备告警，方向安全）。
	ProductDeleteMaxAge = 24 * time.Hour
	// productDeleteBatch 是每个清理事务删除的设备数上限（单个事务 < 1s，第 6.5 节）。
	productDeleteBatch = 500
)

// ErrProductStillExists 表示核实时产品仍存在，或载荷的 productKey 仍属于某个存活的产品（伪造或误投的删除事件）：不写
// 墓碑、不删除，重投不会改变结果，消费者按永久错误转入 DLQ（计为 unverified 并告警）。
var ErrProductStillExists = errors.New("device: 产品仍存在，删除事件未通过核实")

// ErrProductDeletionInvalid 表示删除事件格式非法（缺少产品、productKey 或删除时间）：消费者按永久错误转入 DLQ。
var ErrProductDeletionInvalid = errors.New("device: 产品删除事件非法")

// ProductDeletion 是一条已解码的产品删除事件（dom.product.product.deleted）。
type ProductDeletion struct {
	// TenantID 为产品所属租户（ce-tenant 与消息体 tenant_id 一致）。
	TenantID uuid.UUID
	// ProductID 为产品 ID（aggregate_id）。
	ProductID uuid.UUID
	// ProductKey 为产品标识（载荷 product_key；只在产品状态行不存在时写入）。
	ProductKey string
	// DeleteTime 为消息头的 ce-time（未经核实，处理时限定到 [now − 24h, now]）。
	DeleteTime time.Time
}

// Validate 校验事件字段；非法时返回包装 ErrProductDeletionInvalid 的错误。
func (ev ProductDeletion) Validate() error {
	switch {
	case ev.TenantID == uuid.Nil || ev.ProductID == uuid.Nil:
		return fmt.Errorf("%w: 缺少租户或产品 ID", ErrProductDeletionInvalid)
	case identity.ValidateProductKey(ev.ProductKey) != nil:
		return fmt.Errorf("%w: product_key 不合法", ErrProductDeletionInvalid)
	case ev.DeleteTime.IsZero():
		return fmt.Errorf("%w: 缺少 ce-time", ErrProductDeletionInvalid)
	}
	return nil
}

// ProductDeletionResult 是一次处理的结果。
type ProductDeletionResult struct {
	// DeleteTime 为生效的产品删除时间（墓碑中保存的值）。
	DeleteTime time.Time
	// Deleted 为本次删除的窗口内设备数。
	Deleted int
	// Retained 为窗口之前创建、仍未删除的设备数（保留设备，> 0 时由消费者记 WARN 日志）。
	Retained int64
}

// ProductDeletedDeps 是产品删除处理的依赖。
type ProductDeletedDeps struct {
	Journal ScopeJournal
	// Tx 为业务池的事务入口；Tombstones、Devices、DeviceRepo、Usage 绑定业务池。
	Tx Transactor
	// Products 绕过缓存核实产品 ID 与载荷的 productKey。
	Products   DeletedProductVerifier
	Tombstones ProductTombstoneRepo
	Devices    ProductDevicesRepo
	// DeviceRepo 为设备仓储（软删除，与 DeleteDevice 相同的清理顺序）。
	DeviceRepo DeviceRepo
	Usage      UsageRepo
	Events     EventPublisher
	Auditor    Auditor
	Clock      Clock
	Metrics    ProductDeletedMetrics
	// DeviceMetrics 计数删除的设备（iot_device_devices_deleted_total{cause="product_deleted"}）。
	DeviceMetrics DeviceMetrics
}

// ProductDeletedUsecase 实现 device-dom-product 的业务规则。
type ProductDeletedUsecase struct {
	d ProductDeletedDeps
	// devices 复用设备用例的 deleteLocked（软删除、三种领域事件与审计）。
	devices *DeviceUsecase
}

// NewProductDeletedUsecase 创建产品删除处理用例。
func NewProductDeletedUsecase(d ProductDeletedDeps) *ProductDeletedUsecase {
	return &ProductDeletedUsecase{
		d:       d,
		devices: &DeviceUsecase{d: DeviceDeps{Devices: d.DeviceRepo, Events: d.Events, Auditor: d.Auditor}},
	}
}

// Handle 处理一条产品删除事件（第 6.5 节）：
//   - 字段非法返回 ErrProductDeletionInvalid；
//   - 核实时产品仍存在，或载荷的 productKey 仍属于某个存活的产品，返回 ErrProductStillExists（计为 unverified）；
//   - product 或 PostgreSQL 暂时不可用时原样返回错误（计为 retry，消费者退避重投；已提交的批次与墓碑在重投时保持不变）；
//   - 产品不存在时逐批（每批 500 台、一个事务）写墓碑并删除窗口内设备，最后只读统计保留设备（计为 cleaned）。
func (uc *ProductDeletedUsecase) Handle(ctx context.Context, ev ProductDeletion) (ProductDeletionResult, error) {
	if err := ev.Validate(); err != nil {
		return ProductDeletionResult{}, err
	}
	if err := uc.verify(ctx, ev); err != nil {
		result := ProductDeletionRetry
		if errors.Is(err, ErrProductStillExists) {
			result = ProductDeletionUnverified
		}
		uc.d.Metrics.ProductDeletion(result)
		return ProductDeletionResult{}, err
	}
	res, err := uc.clean(ctx, ev, ClampProductDeleteTime(ev.DeleteTime, uc.d.Clock.Now()))
	if err != nil {
		uc.d.Metrics.ProductDeletion(ProductDeletionRetry)
		return res, err
	}
	uc.d.Metrics.RetainedDevices(res.Retained)
	uc.d.Metrics.ProductDeletion(ProductDeletionCleaned)
	return res, nil
}

// verify 绕过缓存核实删除事件（第 6.5 节「核实」）：产品 ID 与载荷的 productKey 都不再属于存活的产品才通过。只核实
// 产品 ID 时，伪造的事件可以用随机产品 ID 配上同租户在用产品的 productKey，在该产品尚无状态行时抢先建一行带墓碑的状态
// 行，使该产品此后无法建设备；productKey 全局唯一且不复用，按键核实为 PRODUCT_NOT_FOUND 时它只可能属于已删除的产品或
// 从未分配。任一核实返回产品时为 ErrProductStillExists，product 不可用时原样返回错误。
func (uc *ProductDeletedUsecase) verify(ctx context.Context, ev ProductDeletion) error {
	_, err := uc.d.Products.VerifyProduct(ctx, ev.TenantID, ev.ProductID)
	switch {
	case err == nil:
		return fmt.Errorf("%w: %s", ErrProductStillExists, productName(ev.ProductID))
	case !errors.Is(err, ErrProductNotInCatalog):
		return fmt.Errorf("核实产品是否已删除: %w", err)
	}
	owner, err := uc.d.Products.VerifyProductKey(ctx, ev.ProductKey)
	switch {
	case err == nil:
		return fmt.Errorf("%w: %s 的 productKey 仍属于 %s", ErrProductStillExists, productName(ev.ProductID),
			productName(owner.ID))
	case !errors.Is(err, ErrProductNotInCatalog):
		return fmt.Errorf("核实 productKey 是否已释放: %w", err)
	}
	return nil
}

// ClampProductDeleteTime 把未经核实的 ce-time 限定到 [now − ProductDeleteMaxAge, now]（第 6.5 节「删除时间的下界」）。
func ClampProductDeleteTime(ceTime, now time.Time) time.Time {
	floor := now.Add(-ProductDeleteMaxAge)
	switch {
	case ceTime.Before(floor):
		return floor.UTC()
	case ceTime.After(now):
		return now.UTC()
	default:
		return ceTime.UTC()
	}
}

// clean 逐批删除，空批复核确认窗口已清空后才统计保留设备。
func (uc *ProductDeletedUsecase) clean(ctx context.Context, ev ProductDeletion, deleteTime time.Time,
) (ProductDeletionResult, error) {
	var res ProductDeletionResult
	for {
		batch, err := uc.cleanBatch(ctx, ev, deleteTime)
		if err != nil {
			return res, err
		}
		res.DeleteTime = batch.effective
		if batch.drained {
			break
		}
		if batch.deleted > 0 {
			res.Deleted += batch.deleted
			uc.d.DeviceMetrics.DevicesDeleted(DeleteCauseProductDeleted, batch.deleted)
		}
	}
	since := res.DeleteTime.Add(-ProductDeleteWindow)
	err := uc.d.Tx.InReadOnly(ctx, ev.TenantID, func(ctx context.Context) error {
		var err error
		res.Retained, err = uc.d.Devices.CountRetainedDevices(ctx, ev.TenantID, ev.ProductID, since)
		return err
	})
	if err != nil {
		return res, err
	}
	return res, nil
}

type deletionBatch struct {
	effective time.Time
	deleted   int
	drained   bool
}

// cleanBatch 在一个事务内按第 6.1 节的顺序加锁：产品状态行 FOR UPDATE（首次写墓碑）→ 窗口内设备按 id FOR UPDATE →
// 本批设备所在的全部分组按 id FOR UPDATE（整批一次排序）→ 逐台软删除（成员与连接状态的清理由 SoftDeleteDevice 完成）
// 并发布 device.deleted（CAUSE_PRODUCT_DELETED）、device.changed 与 device.access_revoked，审计操作者 system:device →
// 用量行（最后）。等锁期间候选可能全部被删除，只有新快照也查无余项时才能结束。
func (uc *ProductDeletedUsecase) cleanBatch(ctx context.Context, ev ProductDeletion, deleteTime time.Time,
) (deletionBatch, error) {
	var batch deletionBatch
	err := uc.d.Tx.InTx(ctx, ev.TenantID, func(ctx context.Context) error {
		batch = deletionBatch{}
		eff, err := uc.d.Tombstones.Tombstone(ctx, ev.TenantID, ev.ProductID, ev.ProductKey, deleteTime)
		if err != nil {
			return err
		}
		since := eff.Add(-ProductDeleteWindow)
		devices, err := uc.d.Devices.LockWindowDevices(ctx, ev.TenantID, ev.ProductID, since, productDeleteBatch)
		if err != nil {
			return err
		}
		batch.effective = eff
		if len(devices) == 0 {
			more, err := uc.d.Devices.HasWindowDevices(ctx, ev.TenantID, ev.ProductID, since)
			if err != nil {
				return err
			}
			batch.drained = !more
			return nil
		}
		if err := uc.deleteBatch(ctx, ev.TenantID, devices); err != nil {
			return err
		}
		batch.deleted = len(devices)
		return nil
	})
	if err != nil {
		return deletionBatch{}, err
	}
	return batch, nil
}

// deleteBatch 在 cleanBatch 的事务内删除已 FOR UPDATE 的一批设备：整批所在的分组按 id 一次排序加锁 → 逐台软删除 →
// 用量行减去本批台数。调用方已排除空批。
func (uc *ProductDeletedUsecase) deleteBatch(ctx context.Context, tenantID uuid.UUID, devices []*Device) error {
	ids := make([]uuid.UUID, 0, len(devices))
	for _, d := range devices {
		ids = append(ids, d.ID)
	}
	if err := uc.d.Devices.LockDeviceGroups(ctx, tenantID, ids); err != nil {
		return err
	}
	actor := SystemActor(ServiceName)
	for _, d := range devices {
		if err := uc.devices.deleteLocked(ctx, d, CauseProductDeleted, actor); err != nil {
			return err
		}
	}
	if err := uc.d.Usage.RemoveDevices(ctx, tenantID, len(devices)); err != nil {
		return err
	}
	return recordDevices(ctx, uc.d.Journal, tenantID, devices, false)
}
