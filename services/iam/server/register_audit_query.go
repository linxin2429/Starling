package server

import (
	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/data"
	"github.com/dengxinlin/iot-platform/services/iam/internal/service"
)

// registerAuditQuery 注册 AuditService（审计日志与登录日志查询）：两个用例共用调用方解析器，在调用方租户的只读快照中
// 读取 audit_log / login_log。
func registerAuditQuery(w *wireCtx) {
	callers := biz.NewCallerResolver(w.tx, data.NewRoleRepo(w.data), data.NewDepartmentRepo(w.data))
	audits := biz.NewAuditLogUsecase(biz.AuditLogDeps{
		Tx: w.tx, Callers: callers, Audits: data.NewAuditLogReader(w.data), Clock: w.clock,
	})
	logins := biz.NewLoginLogUsecase(biz.LoginLogDeps{
		Tx: w.tx, Callers: callers, Logins: data.NewLoginLogReader(w.data), Clock: w.clock,
	})
	iamv1.RegisterAuditServiceServer(w.grpc.GRPC(), service.NewAuditService(audits, logins, w.pager))
}
