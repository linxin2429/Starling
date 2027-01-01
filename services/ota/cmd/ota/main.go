// Command ota 提供 OTA 服务和数据库迁移入口。
package main

import (
	"os"
	_ "time/tzdata" // distroless 镜像没有时区数据库

	"github.com/linxin2429/Starling/pkg/app/cli"
	"github.com/linxin2429/Starling/services/ota/conf"
	"github.com/linxin2429/Starling/services/ota/server"
)

func main() {
	os.Exit(cli.Execute(cli.Spec{
		Name: conf.Name, Short: "固件升级服务", EnvPrefix: conf.EnvPrefix,
		Serve: server.Serve, Migrate: server.Migrate,
	}))
}
