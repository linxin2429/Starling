// Command data 运行时序数据服务与受控的离线修复命令。
package main

import (
	"os"
	_ "time/tzdata" // GO-83：distroless 镜像内没有时区数据库

	"github.com/spf13/cobra"

	"github.com/linxin2429/Starling/pkg/app/cli"
	"github.com/linxin2429/Starling/services/data/conf"
	"github.com/linxin2429/Starling/services/data/server"
)

func main() {
	os.Exit(cli.Execute(cli.Spec{
		Name:      conf.Name,
		Short:     "时序数据写入、设备数据查询与死信重放",
		EnvPrefix: conf.EnvPrefix,
		Serve:     server.Serve,
		Migrate:   server.Migrate,
		Commands: []*cobra.Command{
			server.ArchiveRecoveryCommand(),
			server.IngestRecoveryCommand(),
			server.PrefixRepairCommand(),
		},
	}))
}
