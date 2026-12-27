// Command push 运行实时订阅服务，提供 serve、version 和 probe 子命令。
package main

import (
	"os"
	_ "time/tzdata" // GO-83：distroless 镜像内没有时区数据库。

	"github.com/linxin2429/Starling/pkg/app/cli"
	"github.com/linxin2429/Starling/services/push/conf"
	"github.com/linxin2429/Starling/services/push/server"
)

func main() {
	os.Exit(cli.Execute(cli.Spec{
		Name: conf.Name, EnvPrefix: conf.EnvPrefix,
		Short: "实时订阅与推送（WebSocket 和 SSE）", Serve: server.Serve,
	}))
}
