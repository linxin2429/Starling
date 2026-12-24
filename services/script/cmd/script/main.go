// Command script 提供脚本服务、受限执行子进程、版本与健康探针命令。
package main

import (
	"os"
	_ "time/tzdata" // 发布镜像中嵌入时区数据

	"github.com/spf13/cobra"

	"github.com/linxin2429/Starling/pkg/app/cli"
	"github.com/linxin2429/Starling/services/script/conf"
	"github.com/linxin2429/Starling/services/script/server"
)

func main() {
	os.Exit(cli.Execute(cli.Spec{
		Name: conf.Name, Short: "设备解析脚本运行服务", EnvPrefix: conf.EnvPrefix,
		Serve: server.Serve, Commands: []*cobra.Command{server.WorkerCommand()},
	}))
}
