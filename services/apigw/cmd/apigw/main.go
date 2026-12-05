// Command apigw 是平台唯一的北向 HTTP 入口（设计文档 docs/design/apigw.md）：按 proto 的 google.api.http 把 REST 转码为
// gRPC，校验用户访问令牌与 AK/SK 签名，把调用主体签为内部主体令牌交给后端，并提供统一错误体、访问日志与限流、幂等。
//
// 子命令：serve（运行服务）、version、probe（容器健康检查），以及运维子命令 revocation reset-epoch（覆盖吊销表纪元）。
// apigw 没有数据库，不提供 migrate。
package main

import (
	"os"
	_ "time/tzdata" // GO-83：distroless 镜像内没有时区数据库

	"github.com/linxin2429/Starling/pkg/app/cli"
	"github.com/linxin2429/Starling/services/apigw/conf"
	"github.com/linxin2429/Starling/services/apigw/server"
)

func main() {
	os.Exit(cli.Execute(cli.Spec{
		Name:      conf.Name,
		Short:     "北向 API 网关（REST 转码、认证、内部令牌、限流与幂等）",
		EnvPrefix: conf.EnvPrefix,
		Serve:     server.Serve,
		Commands:  server.Commands(),
	}))
}
