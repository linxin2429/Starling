// Command rule 启动规则执行或外发服务，支持运行、迁移、来源恢复、探针和版本子命令。
package main

import (
	"os"
	_ "time/tzdata" // 兼容无时区数据库的 distroless 镜像。

	"github.com/spf13/cobra"

	"github.com/linxin2429/Starling/pkg/app/cli"
	"github.com/linxin2429/Starling/services/rule/conf"
	"github.com/linxin2429/Starling/services/rule/server"
)

func main() {
	os.Exit(cli.Execute(cli.Spec{
		Name: conf.Name, Short: "规则编排、运行、订阅和数据转发服务",
		EnvPrefix: conf.EnvPrefix, Serve: server.Serve, Migrate: server.Migrate,
		Commands: []*cobra.Command{server.SourceRecoveryCommand()},
	}))
}
