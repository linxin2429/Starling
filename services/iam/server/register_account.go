package server

import (
	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/pkg/app"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/data"
	"github.com/dengxinlin/iot-platform/services/iam/internal/service"
)

// registerAccount 装配 AccountService（不返回后台组件）：本人账号用例与认证共用 authKit（本人改密共用失败计数与锁定，
// 吊销本人会话与 Logout 共用实现）。
func registerAccount(w *wireCtx) ([]app.Component, error) {
	kit, err := w.authComponents()
	if err != nil {
		return nil, err
	}
	if kit.account == nil {
		kit.account = newAccountUsecase(w, kit.auth)
	}
	iamv1.RegisterAccountServiceServer(w.grpc.GRPC(), service.NewAccountService(kit.account, kit.auth))
	return nil, nil
}

// newAccountUsecase 构造本人账号用例：授权快照与令牌签发同一实现，菜单与 MenuService 同一可见性规则。
func newAccountUsecase(w *wireCtx, auth *biz.AuthUsecase) *biz.AccountUsecase {
	roles, departments := data.NewRoleRepo(w.data), data.NewDepartmentRepo(w.data)
	return biz.NewAccountUsecase(biz.AccountDeps{
		Tx: w.tx, Tenants: w.tenants, Users: data.NewUserRepo(w.data), Sessions: data.NewSessionRepo(w.data),
		Grants: biz.NewSubjectGrants(roles, departments, biz.NewDataScopeComposer(w.infra.metrics)),
		Menus:  biz.NewMenuReader(w.catalog, w.tenants, w.features), Sealer: w.sealer, Auth: auth,
		Auditor: w.auditor, Clock: w.clock,
	})
}
