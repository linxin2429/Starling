// Command processor 消费设备上行，发布标准事件并提供脚本熔断管理接口。
package main

import (
	"os"
	_ "time/tzdata" // GO-83：运行镜像不内置时区数据库

	"github.com/linxin2429/Starling/pkg/app/cli"
	"github.com/linxin2429/Starling/services/processor/conf"
	"github.com/linxin2429/Starling/services/processor/server"
)

func main() {
	os.Exit(cli.Execute(cli.Spec{
		Name: conf.Name, Short: "设备上行处理服务", EnvPrefix: conf.EnvPrefix, Serve: server.Serve,
	}))
}
