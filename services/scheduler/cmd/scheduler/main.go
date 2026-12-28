// Command scheduler 提供一次性定时器和周期计划的内部接口、投递、迁移与健康检查。
package main

import (
	"os"
	_ "time/tzdata" // distroless 镜像内嵌时区数据

	"github.com/linxin2429/Starling/pkg/app/cli"
	"github.com/linxin2429/Starling/services/scheduler/conf"
	"github.com/linxin2429/Starling/services/scheduler/server"
)

func main() {
	os.Exit(cli.Execute(cli.Spec{
		Name: conf.Name, Short: "一次性定时器与周期调度服务", EnvPrefix: conf.EnvPrefix,
		Serve: server.Serve, Migrate: server.Migrate,
	}))
}
