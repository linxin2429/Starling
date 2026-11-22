package server

import (
	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/pkg/app"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/data"
	"github.com/dengxinlin/iot-platform/services/iam/internal/service"
)

// registerDepartment 装配 DepartmentService 与 InternalService.ExpandDepartments 的依赖，并注册部门审计值的编码。
func registerDepartment(w *wireCtx) ([]app.Component, error) {
	departments := data.NewDepartmentRepo(w.data)
	roles := data.NewRoleRepo(w.data)
	uc := biz.NewDepartmentUsecase(biz.DepartmentDeps{
		Tx:          w.tx,
		Callers:     biz.NewCallerResolver(w.tx, roles, departments),
		Departments: departments,
		Roles:       roles,
		Users:       data.NewUserRepo(w.data),
		VersionRepo: data.NewVersionRepo(w.data),
		Versions:    w.versions,
		Events:      w.events,
		Auditor:     w.auditor,
		Clock:       w.clock,
		IDs:         w.ids,
	})
	service.RegisterDepartmentAuditValues(w.auditCodec)
	w.internal.SetDepartments(uc)
	iamv1.RegisterDepartmentServiceServer(w.grpc.GRPC(), service.NewDepartmentService(uc, w.pager))
	return nil, nil
}
