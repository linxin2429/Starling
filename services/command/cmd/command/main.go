// Command command 启动设备指令服务，支持运行、迁移、探针和版本子命令。
package main

import (
	"os"
	_ "time/tzdata" // 兼容无时区数据库的 distroless 镜像。

	"github.com/linxin2429/Starling/pkg/app/cli"
	"github.com/linxin2429/Starling/services/command/conf"
	"github.com/linxin2429/Starling/services/command/server"
)

func main() {
	os.Exit(cli.Execute(cli.Spec{
		Name: conf.Name, Short: "设备指令、离线队列、应答和产品广播服务",
		EnvPrefix: conf.EnvPrefix, Serve: server.Serve, Migrate: server.Migrate,
	}))
}
