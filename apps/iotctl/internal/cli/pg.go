package cli

import (
	"fmt"
	"strings"

	"github.com/spf13/cobra"

	"github.com/linxin2429/Starling/apps/iotctl/internal/config"
	"github.com/linxin2429/Starling/apps/iotctl/internal/pginit"
)

func (a *app) pgCommand() *cobra.Command {
	var service string
	pg := &cobra.Command{Use: "pg", Short: "PostgreSQL 服务分库与最小权限账号"}
	initCmd := &cobra.Command{
		Use: "init --service <服务名>", Short: "幂等准备一个服务的数据库、登录角色与默认权限",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := a.loadConfig(cmd)
			if err != nil {
				return err
			}
			if err := cfg.PG.ValidateFiles(func(key string) bool {
				prefix := config.EnvPrefix + "PG__"
				env := a.deps.Environ()
				for _, kv := range env {
					name, _, _ := strings.Cut(kv, "=")
					normal := strings.ReplaceAll(strings.ToUpper(name), ".", "__")
					if normal == prefix+strings.TrimSuffix(key, "_FILE") {
						return false
					}
				}
				return lookupEnv(env, prefix+key) != ""
			}); err != nil {
				return err
			}
			strict := cfg.IsProd() || cfg.Env == config.EnvStaging
			if err := pginit.Init(cmd.Context(), cfg.PG, service, strict); err != nil {
				return err
			}
			_, err = fmt.Fprintf(cmd.OutOrStdout(), "iot_%s 已初始化，已有角色口令保持不变\n", service)
			return err
		},
	}
	initCmd.Flags().StringVar(&service, "service", "", "拥有 PostgreSQL 库的服务名（一次只处理一个）")
	pg.AddCommand(initCmd)
	return pg
}
