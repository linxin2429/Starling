package server

import (
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/data"
	"github.com/linxin2429/Starling/services/iam/internal/service"
)

// registerRole 装配 RoleService。
func registerRole(w *wireCtx) ([]app.Component, error) {
	roles := data.NewRoleRepo(w.data)
	departments := data.NewDepartmentRepo(w.data)
	uc := biz.NewRoleUseCase(biz.RoleDeps{
		Tx: w.tx, Callers: biz.NewCallerResolver(w.tx, roles, departments), Grants: biz.NewGrantChecker(w.catalog),
		Catalog: w.catalog, Roles: roles, Departments: departments, Versions: w.versions, Auditor: w.auditor,
		Clock: w.clock, IDs: w.ids,
	})
	service.RegisterRoleAudit(w.auditCodec)
	iamv1.RegisterRoleServiceServer(w.grpc.GRPC(), service.NewRoleService(uc, w.pager))
	return nil, nil
}
