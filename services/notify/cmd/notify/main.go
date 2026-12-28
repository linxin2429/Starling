// Command notify 启动通知控制面或专用外发执行进程，也可独立执行迁移及分区维护。
package main

import (
	"os"
	_ "time/tzdata" // 无时区文件的运行镜像也要支持日历计算。

	"github.com/spf13/cobra"

	"github.com/linxin2429/Starling/pkg/app/cli"
	"github.com/linxin2429/Starling/services/notify/conf"
	"github.com/linxin2429/Starling/services/notify/server"
)

func main() {
	os.Exit(cli.Execute(cli.Spec{
		Name: conf.Name, Short: "通知治理、本人站内信与受控派发", EnvPrefix: conf.EnvPrefix,
		Serve: server.Serve, Migrate: server.Migrate,
		Commands: []*cobra.Command{server.RepairCommand()},
	}))
}
