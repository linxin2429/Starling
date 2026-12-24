// Command connector 运行 MQTT 接入节点，提供代标记重置和健康探测。
package main

import (
	"os"
	_ "time/tzdata" // GO-83：distroless 镜像不提供时区数据库

	"github.com/spf13/cobra"

	"github.com/linxin2429/Starling/pkg/app/cli"
	"github.com/linxin2429/Starling/services/connector/conf"
	"github.com/linxin2429/Starling/services/connector/server"
)

func main() {
	os.Exit(cli.Execute(cli.Spec{
		Name: conf.Name, Short: "MQTT 接入与会话管理", EnvPrefix: conf.EnvPrefix, Serve: server.Serve,
		Commands: []*cobra.Command{{
			Use: "reset-generations", Short: "重置所有分片的凭证代标记，强制重新核对缓存", Args: cobra.NoArgs,
			RunE: func(cmd *cobra.Command, _ []string) error {
				file, err := cmd.Flags().GetString("config")
				if err != nil {
					return err
				}
				return server.ResetGenerations(cmd.Context(), file)
			},
		}},
	}))
}
