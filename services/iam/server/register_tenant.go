package server

import (
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/data"
	"github.com/linxin2429/Starling/services/iam/internal/service"
)

// registerTenant 装配 TenantService、内部状态与配额查询，并注册租户审计值的编码。
func registerTenant(w *wireCtx) ([]app.Component, error) {
	uc := newTenantUsecase(w)
	service.RegisterTenantAudit(w.auditCodec)
	iamv1.RegisterTenantServiceServer(w.grpc.GRPC(), service.NewTenantService(uc, w.pager))
	w.internal.SetTenantStates(uc, w.pager)
	return nil, nil
}

// newTenantUsecase 构造租户用例（serve 与运维子命令共用：建租户编排使用共享的口令与 PII 组件）。
func newTenantUsecase(w *wireCtx) *biz.TenantUsecase {
	return biz.NewTenantUsecase(biz.TenantDeps{
		Tx: w.tx, Versions: w.versions, Tenants: w.tenants, Repo: data.NewTenantRepo(w.data),
		Catalog: w.catalog, Features: w.features,
		Templates: w.catalogSync, Roles: data.NewRoleRepo(w.data), Users: data.NewUserRepo(w.data),
		Apps:      data.NewAppRepo(w.data),
		Passwords: w.passwords, Sealer: w.sealer, Bounds: w.bounds, Events: w.events, Auditor: w.auditor,
		Clock: w.clock, IDs: w.ids,
	})
}
