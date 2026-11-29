package server

import (
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/service"
)

// registerMenu 装配 MenuService。
func registerMenu(w *wireCtx) ([]app.Component, error) {
	menus := biz.NewMenuReader(w.catalog, w.tenants, w.features)
	iamv1.RegisterMenuServiceServer(w.grpc.GRPC(), service.NewMenuService(menus, w.pager))
	return nil, nil
}
