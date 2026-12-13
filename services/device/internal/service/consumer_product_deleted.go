package service

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/google/uuid"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/broadcast"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// 产品删除事件的 subject 与 ce-type（product 设计第 10 节，MQ ce-type 表）。
const (
	// ProductDeletedSubject 是 device-dom-product 的过滤 subject。
	ProductDeletedSubject = "dom.product.product.deleted"
	// ProductDeletedType 是产品删除事件的 ce-type。
	ProductDeletedType = "iot.product.product.deleted.v1"
)

// productAggregate 是产品删除事件的聚合类型（aggregate_id 为产品 ID）。
const productAggregate = "product"

// ProductDeletedConsumer 是 device-dom-product 的消息处理器（传输层，MQ-02，设计第 6.5 节）：校验并解码产品删除事件，交给
// biz.ProductDeletedUsecase 处理，并把结果映射为 pkg/mq 的确认语义；墓碑产品下保留的存量设备在这里记一次 WARN 日志。
type ProductDeletedConsumer struct {
	uc     *biz.ProductDeletedUsecase
	logger *slog.Logger
}

// NewProductDeletedConsumer 创建产品删除事件处理器。
func NewProductDeletedConsumer(uc *biz.ProductDeletedUsecase, logger *slog.Logger) *ProductDeletedConsumer {
	return &ProductDeletedConsumer{uc: uc, logger: logger}
}

// Handle 实现 mq.Handler：ce-type 不是产品删除事件时跳过（MQ-51）；格式非法、租户不一致与核实时产品仍存在以 mq.Permanent
// 返回（进 dlq.device.device-dom-product，后者计为 unverified）；product 或 PostgreSQL 不可用等错误原样返回，由 pkg/mq
// 退避重投（MaxDeliver 12，约 10～18 分钟）。
func (c *ProductDeletedConsumer) Handle(ctx context.Context, d *mq.Delivery) error {
	if d.Type() != ProductDeletedType {
		return mq.ErrSkip
	}
	ev, err := decodeProductDeleted(&d.Message)
	if err != nil {
		return mq.Permanent(fmt.Errorf("%w: %w", biz.ErrProductDeletionInvalid, err))
	}
	ctx = systemContext(ctx, ev.TenantID)
	res, err := c.uc.Handle(ctx, ev)
	if errors.Is(err, biz.ErrProductDeletionInvalid) || errors.Is(err, biz.ErrProductStillExists) {
		return mq.Permanent(err)
	}
	if err != nil {
		return err
	}
	if res.Retained > 0 {
		c.logger.WarnContext(ctx, "墓碑产品下保留了删除窗口之前创建的设备，需按 runbook 核对后删除",
			slog.String(log.KeyTenantID, ev.TenantID.String()), slog.String("product_id", ev.ProductID.String()),
			slog.Int64("retained", res.Retained), slog.Int("deleted", res.Deleted))
	}
	return nil
}

// decodeProductDeleted 校验 ce-type、ce-tenant 与消息体 tenant_id 一致（broadcast.DecodeDomainEvent），并取出聚合（产品 ID）、
// 载荷的 productKey 与消息头的 ce-time；字段取值的校验在 biz（ProductDeletion.Validate）。
func decodeProductDeleted(m *mq.Message) (biz.ProductDeletion, error) {
	var payload productv1.ProductDeletedPayload
	ev, err := broadcast.DecodeDomainEvent(m, ProductDeletedType, &payload)
	if err != nil {
		return biz.ProductDeletion{}, err
	}
	if ev.GetAggregateType() != productAggregate {
		return biz.ProductDeletion{}, fmt.Errorf("aggregate_type 为 %q，期望 product", ev.GetAggregateType())
	}
	productID, err := uuid.Parse(ev.GetAggregateId())
	if err != nil {
		return biz.ProductDeletion{}, fmt.Errorf("aggregate_id 非法: %w", err)
	}
	return biz.ProductDeletion{
		TenantID: m.Tenant(), ProductID: productID, ProductKey: payload.GetProductKey(), DeleteTime: m.Time(),
	}, nil
}
