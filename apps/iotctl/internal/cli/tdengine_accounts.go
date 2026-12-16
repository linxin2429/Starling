package cli

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/spf13/cobra"

	"github.com/linxin2429/Starling/apps/iotctl/internal/config"
	"github.com/linxin2429/Starling/pkg/tdx"
)

func (t *tdCmd) accountsCommand() *cobra.Command {
	var check, dryRun bool
	cmd := &cobra.Command{
		Use:   "accounts",
		Short: "核查 iot_writer 和 iot_reader，只补建缺失账号，保留既有口令（TD-52）",
		Long: "核查 iot_writer 和 iot_reader，只补建缺失账号，保留既有口令（TD-52）。\n" +
			"口令由 IOT_IOTCTL_TDENGINE__PASSWORD_FILE、IOT_IOTCTL_TD_ACCOUNTS__WRITER_PASSWORD_FILE\n" +
			"和 IOT_IOTCTL_TD_ACCOUNTS__READER_PASSWORD_FILE 提供。仅继承 --config，不接受建库参数。",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			for _, name := range []string{"profile", "replica", "vgroups", "cachesize", "db"} {
				if cmd.Flags().Changed(name) {
					return fmt.Errorf("tdengine accounts 不适用库参数 --%s", name)
				}
			}
			cfg, err := t.a.loadConfig(cmd)
			if err != nil {
				return err
			}
			if dryRun {
				return printf(cmd.OutOrStdout(), "%s、%s 仅补建缺失账号（SYSINFO 0），不修改已有口令\n",
					tdx.WriterAccount, tdx.ReaderAccount)
			}
			if err := checkTDAccountFiles(t.a.deps.Environ()); err != nil {
				return err
			}
			if err := cfg.TDAccounts.Validate(cfg.TDengine, cfg.StrictSecrets()); err != nil {
				return err
			}
			return t.runAccounts(cmd, cfg, check)
		},
	}
	cmd.Flags().BoolVar(&check, "check", false, "只检查账号属性和实际登录，缺失或异常时返回非零")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "只列出固定账号及创建策略，不连接 TDengine")
	cmd.MarkFlagsMutuallyExclusive("check", "dry-run")
	return cmd
}

// checkTDAccountFiles 不允许以明文环境变量、别名或多份来源覆盖 Secret。
func checkTDAccountFiles(env []string) error {
	for _, key := range []string{"TDENGINE__PASSWORD", "TD_ACCOUNTS__WRITER_PASSWORD", "TD_ACCOUNTS__READER_PASSWORD"} {
		full := config.EnvPrefix + key
		seen := 0
		for _, kv := range env {
			name, value, _ := strings.Cut(kv, "=")
			normalized := strings.ReplaceAll(strings.ToUpper(name), ".", "__")
			switch normalized {
			case full:
				return fmt.Errorf("%s 只允许通过 %s_FILE 提供", full, full)
			case full + "_FILE":
				if name != full+"_FILE" || value == "" {
					return fmt.Errorf("请使用规范的 %s_FILE 变量并提供文件路径", full)
				}
				seen++
			}
		}
		if seen != 1 {
			return fmt.Errorf("必须提供唯一的 %s_FILE", full)
		}
	}
	return nil
}

func (t *tdCmd) runAccounts(cmd *cobra.Command, cfg config.Config, check bool) (err error) {
	admin, closeFn, err := t.open(cmd, cfg)
	if err != nil {
		return errors.New("TDengine 管理连接失败，请核对端点、传输安全设置和 root 口令文件")
	}
	defer func() {
		if closeFn() != nil {
			err = errors.Join(err, errors.New("关闭 TDengine 管理连接失败"))
		}
	}()
	// OpenTDengine 默认调用 tdx.Open，建立连接后会用 PingContext 验证实际登录。
	verify := func(ctx context.Context, name, password string) error {
		conn := cfg.TDengine
		conn.User, conn.Password = name, password
		_, closeUser, openErr := t.a.deps.OpenTDengine(ctx, conn)
		if openErr != nil {
			return openErr
		}
		return closeUser()
	}
	results, err := cfg.TDAccounts.EnsureAccounts(cmd.Context(), admin, verify, check)
	if err != nil {
		return err
	}
	for _, result := range results {
		status := "已核验，口令保持不变"
		if result.Created {
			status = "已创建并核验"
		}
		if err := printf(cmd.OutOrStdout(), "%s %s（SYSINFO 0）\n", result.Name, status); err != nil {
			return err
		}
	}
	return nil
}
