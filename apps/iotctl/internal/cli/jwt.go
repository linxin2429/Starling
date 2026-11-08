package cli

import (
	"errors"
	"time"

	"github.com/spf13/cobra"

	"github.com/dengxinlin/iot-platform/apps/iotctl/internal/jwtkeys"
)

// jwtCmd 是 jwt 子命令共享的状态。
type jwtCmd struct {
	a   *app
	dir string
}

func (j *jwtCmd) mgr() *jwtkeys.Manager { return jwtkeys.NewManager(j.dir, j.a.deps.Clock) }

func (a *app) jwtCommand() *cobra.Command {
	j := &jwtCmd{a: a}
	cmd := &cobra.Command{
		Use:   "jwt",
		Short: "用户访问令牌的 Ed25519 签名密钥：初始化、两阶段轮换、退役",
		PersistentPreRunE: func(*cobra.Command, []string) error {
			if j.dir == "" {
				return errors.New("请用 --dir 指定 JWT 密钥目录")
			}
			return nil
		},
	}
	cmd.PersistentFlags().StringVar(&j.dir, "dir", "", "JWT 密钥目录（私钥 0600，公钥、JWKS 与清单 0644）")
	cmd.AddCommand(j.initCommand(), j.rotateCommand(), j.activateCommand(), j.retireCommand(), j.statusCommand())
	return cmd
}

func (j *jwtCmd) initCommand() *cobra.Command {
	var force bool
	initCmd := &cobra.Command{
		Use:   "init",
		Short: "生成第一把签名密钥、JWKS 与清单",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			kid, err := j.mgr().Init(force)
			if err != nil {
				return err
			}
			return printf(cmd.OutOrStdout(), "JWT 签名密钥已生成：kid=%s（私钥文件 jwt-%s.key，0600）\n", kid, kid)
		},
	}
	initCmd.Flags().BoolVar(&force, "force", false, "覆盖已有的清单（已签发的令牌将无法验证，慎用）")
	return initCmd
}

func (j *jwtCmd) rotateCommand() *cobra.Command {
	var activate bool
	rotateCmd := &cobra.Command{
		Use:   "rotate",
		Short: "生成待启用的新密钥并发布到 JWKS；全部校验方刷新 JWKS 后执行 jwt activate",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			kid, err := j.mgr().Rotate(activate)
			if err != nil {
				return err
			}
			if activate {
				return printf(cmd.OutOrStdout(), "新签名密钥已生成并启用：kid=%s\n", kid)
			}
			return printf(cmd.OutOrStdout(), "新密钥已发布到 JWKS（待启用）：kid=%s\n", kid)
		},
	}
	rotateCmd.Flags().BoolVar(&activate, "activate", false, "生成后立即启用（仅开发环境或确认校验方会立即刷新 JWKS 时使用）")
	return rotateCmd
}

func (j *jwtCmd) activateCommand() *cobra.Command {
	var activateKID string
	activateCmd := &cobra.Command{
		Use:   "activate",
		Short: "启用待启用的密钥，原签名密钥降为只验签",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			kid, err := j.mgr().Activate(activateKID)
			if err != nil {
				return err
			}
			return printf(cmd.OutOrStdout(), "签名密钥已切换为 kid=%s；重启或热加载签发方（iam）后生效\n", kid)
		},
	}
	activateCmd.Flags().StringVar(&activateKID, "kid", "", "要启用的密钥（为空时取唯一的待启用密钥）")
	return activateCmd
}

func (j *jwtCmd) retireCommand() *cobra.Command {
	var retireKID string
	retireCmd := &cobra.Command{
		Use:   "retire",
		Short: "移除只验签的旧密钥（旧令牌全部过期后执行）",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if retireKID == "" {
				return errors.New("请用 --kid 指定要退役的密钥")
			}
			if err := j.mgr().Retire(retireKID); err != nil {
				return err
			}
			return printf(cmd.OutOrStdout(), "已退役密钥 kid=%s\n", retireKID)
		},
	}
	retireCmd.Flags().StringVar(&retireKID, "kid", "", "要退役的密钥")
	return retireCmd
}

func (j *jwtCmd) statusCommand() *cobra.Command {
	var asJSON bool
	statusCmd := &cobra.Command{
		Use:   "status",
		Short: "列出密钥及其状态",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			man, err := j.mgr().Load()
			if err != nil {
				return err
			}
			if asJSON {
				return writeJSON(cmd.OutOrStdout(), man)
			}
			for _, k := range man.Keys {
				if err := printf(cmd.OutOrStdout(), "%-8s %s  创建于 %s\n", k.Status, k.ID,
					k.CreatedAt.Format(time.RFC3339)); err != nil {
					return err
				}
			}
			return nil
		},
	}
	statusCmd.Flags().BoolVar(&asJSON, "json", false, "以 JSON 输出")
	return statusCmd
}
