package server

import (
	"context"
	stduuid "uuid"

	"github.com/google/uuid"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/quota"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/data"
	"github.com/linxin2429/Starling/services/device/internal/service"
)

// registerDevice 装配设备服务 DeviceService（设备、凭证、DSL 列表，设计第 6.1～6.4 节），并注册设备的审计值编码。
// 写操作与点查询在业务池（tx），DSL 列表与计数在查询池（queryTx，语句超时 query.statement_timeout）与按租户的查询并发。
func registerDevice(w *wireCtx) ([]app.Component, error) {
	secrets, err := data.NewDeviceSecrets(w.envelope)
	if err != nil {
		return nil, err
	}
	metrics, err := data.NewDeviceMetrics(w.app.Metrics(), w.metrics)
	if err != nil {
		return nil, err
	}
	devices := data.NewDeviceRepo(w.data)
	queries := data.NewDeviceQueryRepo(w.queryData)
	uc := biz.NewDeviceUsecase(biz.DeviceDeps{
		Journal: w.journal,
		Tx:      w.tx, QueryTx: w.queryTx, Events: w.events, Auditor: w.auditor, Clock: w.clock, IDs: w.ids,
		Devices: devices, Queries: queries, Topology: devices, SubDevices: queries,
		GatewayLimit: func(ctx context.Context, tenant uuid.UUID) (int64, error) {
			limits, err := w.quotas.Get(ctx, stduuid.UUID(tenant))
			if err != nil {
				return 0, err
			}
			return limits.Limit(quota.SubDevicesPerGateway), nil
		},
		FilterRefs: data.NewFilterRefRepo(w.queryData), ProductStates: data.NewProductStateRepo(w.data),
		Usage: data.NewUsageRepo(w.data, w.metrics), Products: w.products, Scope: w.scope, Secrets: secrets,
		BatchLimiter: w.batch, SecretLimiter: w.secret, QueryLimiter: w.queryLimiter, Metrics: metrics,
		Quota: biz.DeviceQuota{DevicesPerTenant: w.cfg.Quota.DevicesPerTenant},
	})
	debug := biz.NewDebugUsecase(biz.DebugDeps{
		Devices: uc, Products: w.products, Injector: data.NewDebugUplink(w.publisher, w.cfg.Partitions()),
		Limiter: w.debug, Tx: w.tx, Auditor: w.auditor, Clock: w.clock, IDs: w.ids,
	})
	service.RegisterDeviceAudit(w.auditCodec)
	devicev1.RegisterDeviceServiceServer(w.grpc.GRPC(), service.NewDeviceService(uc, debug, w.pager))
	return nil, nil
}
