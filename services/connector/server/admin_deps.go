// Package server 是接入服务的组合根，负责装配接入节点、后台任务与管理接口。
package server

import (
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

// adminDeps 只包含装配两个管理 RPC 所需的依赖，令牌验证、角色权限在 gRPC 拦截器中完成。
type adminDeps struct {
	app       *app.App
	grpc      *grpcx.Server
	cache     *cache.Client
	device    devicev1.InternalServiceClient
	products  *productclient.Cache
	publisher *mq.Publisher
	control   biz.Controller
}
