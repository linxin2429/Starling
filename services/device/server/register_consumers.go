package server

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/health"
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
	// 每分区 MaxAckPending 1500 ≥ 4 副本 ×（BatchSize 100 + 并发批数 2 × MaxBatch 100），为退避重投预留 300 条。
	// MaxWait 是低流量时状态落库的额外延迟上限；重连尖峰时每副本每分区约 210 条/秒，100 ms 凑成约 20 条，
	// 数据库与 device 的 CPU 约为每批 5 条（20 ms）时的三分之一。
	statusMaxDeliver     = 20
	statusAckWait        = 30 * time.Second
	statusHandlerTimeout = 10 * time.Second
	statusBatchSize      = 100
	statusMaxBatch       = 100
	statusMaxWait        = 100 * time.Millisecond
	statusMaxAckPending  = 1500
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
	// EVENTS 按兴趣保留。首次就绪前须确保每个分区已有订阅，不能只检查 NATS 是否连通。
	w.app.Health().Register(
		consumerStartup(productDeletedDurable, deleted.Ready()),
		consumerStartup(statusDurable, status.Ready()),
	)
	return []app.Component{deleted, status}, nil
}

// consumerStartup 只检查首次启动。Ready 在全部流建好 durable 并订阅通告后关闭，暂停拉取不影响它。
func consumerStartup(name string, ready <-chan struct{}) health.Checker {
	return health.Func(name, func(context.Context) error {
		select {
		case <-ready:
			return nil
		default:
			return errors.New("device: 等待消费者建立全部 durable 并订阅通告")
		}
	})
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
	devices := data.NewDeviceRepo(w.data)
	uc := biz.NewProductDeletedUsecase(biz.ProductDeletedDeps{
		Journal: w.journal,
		Tx:      w.tx, Products: w.products, Tombstones: data.NewProductStateRepo(w.data), Devices: devices,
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
		MaxBatch: statusMaxBatch, MaxWait: statusMaxWait, BatchHandler: service.NewStatusConsumer(uc).HandleBatch,
	})
	if err != nil {
		return nil, fmt.Errorf("device: 创建 %s 消费者: %w", statusDurable, err)
	}
	return c, nil
}
