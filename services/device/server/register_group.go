package server

import (
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/data"
	"github.com/linxin2429/Starling/services/device/internal/service"
)

// registerGroup 装配分组服务 DeviceGroupService（静态与动态分组、成员增删，设计第 5.6 节），并注册分组的审计值编码。
// 分组的读写与成员增删都在业务池（tx）；成员增删按租户经 ratelimit.batch 限流；被拒的动态分组条件计入
// iot_device_filter_rejections_total（与设备列表共用 T2 的指标）。
func registerGroup(w *wireCtx) ([]app.Component, error) {
	metrics, err := data.NewDeviceMetrics(w.app.Metrics(), w.metrics)
	if err != nil {
		return nil, err
	}
	uc := biz.NewGroupUsecase(biz.GroupDeps{
		Journal: w.journal,
		Tx:      w.tx, Auditor: w.auditor, IDs: w.ids, Groups: data.NewGroupRepo(w.data, w.metrics),
		Usage: data.NewUsageRepo(w.data, w.metrics), Scope: w.scope, BatchLimiter: w.batch, Metrics: metrics,
		Quota: biz.GroupQuota{
			GroupsPerTenant:       w.cfg.Quota.DeviceGroupsPerTenant,
			DevicesPerStaticGroup: w.cfg.Quota.DevicesPerStaticGroup,
		},
	})
	service.RegisterGroupAudit(w.auditCodec)
	devicev1.RegisterDeviceGroupServiceServer(w.grpc.GRPC(), service.NewDeviceGroupService(uc, w.pager))
	return nil, nil
}
