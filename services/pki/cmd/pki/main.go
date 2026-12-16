// Command pki 提供证书服务、数据库迁移、离线导入与健康检查命令。
package main

import (
	"os"
	_ "time/tzdata" // distroless 中嵌入时区数据

	"github.com/spf13/cobra"

	"github.com/linxin2429/Starling/pkg/app/cli"
	"github.com/linxin2429/Starling/services/pki/conf"
	"github.com/linxin2429/Starling/services/pki/server"
)

func main() {
	os.Exit(cli.Execute(cli.Spec{
		Name: conf.Name, Short: "设备证书签发与吊销服务", EnvPrefix: conf.EnvPrefix,
		Serve: server.Serve, Migrate: server.Migrate, Commands: []*cobra.Command{importCommand()},
	}))
}

func importCommand() *cobra.Command {
	var dir string
	c := &cobra.Command{
		Use: "import-ca --dir <目录>", Short: "校验并导入 iotctl 生成的中间 CA 密封包", Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			path, err := cmd.Flags().GetString("config")
			if err != nil {
				return err
			}
			return server.ImportCA(cmd.Context(), path, dir)
		},
	}
	c.Flags().StringVar(&dir, "dir", "", "密封包目录，须包含 pki.json")
	return c
}
