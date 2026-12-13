package server

import (
	"fmt"
	"time"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/services/device/conf"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/data"
	"github.com/linxin2429/Starling/services/device/internal/service"
)

// durable 名与参数（设计第 6.5、6.6、10 节）。并发取 conf 的消费者并发常量，与业务池的连接预算校验一致（第 12 节）。
const (
	// productDeletedDurable 是产品删除处理的 durable（stream DOMAIN，死信 dlq.device.device-dom-product）。
	productDeletedDurable = "device-dom-product"
	// statusDurable 是状态落库的 durable（每个 EVENTS_{p} 一个，死信 dlq.device.device-status）。
	statusDurable = "device-status"

	// device-dom-product：有副作用但以状态实现幂等，MaxDeliver 12 容忍 product 约 10 分钟的不可用；
	// MaxAckPending 4 ≥ 2 副本 × 并发 1 × BatchSize 2（MQ-53）。
	productDeletedMaxDeliver     = 12
	productDeletedAckWait        = 30 * time.Second
	productDeletedHandlerTimeout = 24 * time.Second
	productDeletedBatchSize      = 2
	productDeletedMaxAckPending  = 4

	// device-status：条件 UPSERT 天然幂等，MaxDeliver 20 容忍约 30 分钟的 PG 不可用；
	// 每分区 MaxAckPending 400 ≥ 2 副本 × 每分区并发 1 × BatchSize 100。
	statusMaxDeliver     = 20
	statusAckWait        = 30 * time.Second
	statusHandlerTimeout = 10 * time.Second
	statusBatchSize      = 100
	statusMaxAckPending  = 400
)

// registerConsumers 装配 durable 消费者 device-dom-product 与 device-status（设计第 6.5、6.6 节），经 wireCtx.mq 构造
// mq.Consumer 并作为组件返回。两者都在业务池（tx）上执行；产品删除复用设备仓储的软删除与 T2 的设备指标
// （iot_device_devices_deleted_total{cause="product_deleted"}）。
func registerConsumers(w *wireCtx) ([]app.Component, error) {
	deleted, err := newProductDeletedConsumer(w)
	if err != nil {
		return nil, err
	}
	status, err := newStatusConsumer(w)
	if err != nil {
		return nil, err
	}
	return []app.Component{deleted, status}, nil
}

// newProductDeletedConsumer 构造 device-dom-product（DOMAIN 上过滤 dom.product.product.deleted）。
func newProductDeletedConsumer(w *wireCtx) (*mq.Consumer, error) {
	deviceMetrics, err := data.NewDeviceMetrics(w.app.Metrics(), w.metrics)
	if err != nil {
		return nil, err
	}
	metrics, err := data.NewProductDeletedMetrics(w.app.Metrics())
	if err != nil {
		return nil, err
	}
	// 产品目录由 T1 以 biz.ProductCatalog 装配（data.ProductCatalog），核实删除事件另需按 productKey 绕过缓存的读取
	verifier, ok := w.products.(biz.DeletedProductVerifier)
	if !ok {
		return nil, fmt.Errorf("device: 产品目录 %T 不支持删除事件的核实", w.products)
	}
	devices := data.NewDeviceRepo(w.data)
	uc := biz.NewProductDeletedUsecase(biz.ProductDeletedDeps{
		Tx: w.tx, Products: verifier, Tombstones: data.NewProductStateRepo(w.data), Devices: devices,
		DeviceRepo: devices, Usage: data.NewUsageRepo(w.data, w.metrics), Events: w.events, Auditor: w.auditor,
		Clock: w.clock, Metrics: metrics, DeviceMetrics: deviceMetrics,
	})
	c, err := mq.NewConsumer(w.mq, mq.ConsumerSpec{
		Service: data.ServiceName, Durable: productDeletedDurable, Streams: []string{mq.StreamDomain},
		FilterSubjects: []string{service.ProductDeletedSubject}, AckWait: productDeletedAckWait,
		HandlerTimeout: productDeletedHandlerTimeout, MaxDeliver: productDeletedMaxDeliver,
		MaxAckPending: productDeletedMaxAckPending, BatchSize: productDeletedBatchSize,
		Concurrency: conf.ProductDeletedConcurrency,
		Handler:     service.NewProductDeletedConsumer(uc, w.app.Logger()).Handle,
	})
	if err != nil {
		return nil, fmt.Errorf("device: 创建 %s 消费者: %w", productDeletedDurable, err)
	}
	return c, nil
}

// newStatusConsumer 构造 device-status（每个 EVENTS_{p} 一个 durable，过滤 iot.evt.*.status.>）。
func newStatusConsumer(w *wireCtx) (*mq.Consumer, error) {
	metrics, err := data.NewConnectivityMetrics(w.app.Metrics())
	if err != nil {
		return nil, err
	}
	uc := biz.NewConnectivityUsecase(biz.ConnectivityDeps{
		Tx: w.tx, Repo: data.NewConnectivityRepo(w.data), Metrics: metrics,
	})
	c, err := mq.NewConsumer(w.mq, mq.ConsumerSpec{
		Service: data.ServiceName, Durable: statusDurable, Streams: mq.EventsStreamNames(w.cfg.Partitions()),
		FilterSubjects: []string{mq.EventTypeFilter(mq.EventTypeStatus)}, AckWait: statusAckWait,
		HandlerTimeout: statusHandlerTimeout, MaxDeliver: statusMaxDeliver, MaxAckPending: statusMaxAckPending,
		BatchSize: statusBatchSize, Concurrency: conf.StatusConcurrencyPerPartition,
		Handler: service.NewStatusConsumer(uc).Handle,
	})
	if err != nil {
		return nil, fmt.Errorf("device: 创建 %s 消费者: %w", statusDurable, err)
	}
	return c, nil
}
