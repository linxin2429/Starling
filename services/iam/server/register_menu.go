package server

import (
	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/pkg/app"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/service"
)

// registerMenu 装配 MenuService。
func registerMenu(w *wireCtx) ([]app.Component, error) {
	menus := biz.NewMenuReader(w.catalog, w.tenants, w.features)
	iamv1.RegisterMenuServiceServer(w.grpc.GRPC(), service.NewMenuService(menus, w.pager))
	return nil, nil
}
