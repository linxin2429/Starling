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
			env := a.deps.Environ()
			cfg, err := a.loadConfigFrom(cmd, env)
			if err != nil {
				return err
			}
			if err := cfg.PG.ValidateFiles(func(key string) bool {
				return secretFileSet(env, "PG", key)
			}); err != nil {
				return err
			}
			strict := cfg.StrictSecrets()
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

// secretFileSet 拒绝同名明文输入，包含配置加载器接受的点分隔和大小写变体。
func secretFileSet(env []string, section, key string) bool {
	prefix := config.EnvPrefix + section + "__"
	found := false
	for _, kv := range env {
		name, value, _ := strings.Cut(kv, "=")
		normal := strings.ReplaceAll(strings.ToUpper(name), ".", "__")
		switch normal {
		case prefix + strings.TrimSuffix(key, "_FILE"):
			return false
		case prefix + key:
			if found || name != normal || value == "" {
				return false
			}
			found = true
		}
	}
	return found
}
