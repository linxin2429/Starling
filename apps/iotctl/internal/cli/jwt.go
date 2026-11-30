package cli

import (
	"errors"
	"time"

	"github.com/spf13/cobra"

	"github.com/linxin2429/Starling/apps/iotctl/internal/jwtkeys"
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
		Short: "Ed25519 签名密钥：密钥集的初始化、两阶段轮换、退役，以及按指定 kid 生成独立密钥对",
		PersistentPreRunE: func(*cobra.Command, []string) error {
			if j.dir == "" {
				return errors.New("请用 --dir 指定 JWT 密钥目录")
			}
			return nil
		},
	}
	cmd.PersistentFlags().StringVar(&j.dir, "dir", "", "JWT 密钥目录（私钥 0600，公钥、JWKS 与清单 0644）")
	cmd.AddCommand(j.initCommand(), j.rotateCommand(), j.activateCommand(), j.retireCommand(), j.statusCommand(),
		j.keypairCommand())
	return cmd
}

func (j *jwtCmd) keypairCommand() *cobra.Command {
	var (
		kid   string
		force bool
	)
	keypairCmd := &cobra.Command{
		Use:   "keypair",
		Short: "按指定 kid 生成一对 Ed25519 密钥：<dir>/<kid>.key（PKCS#8 PEM，0600）与 <dir>/<kid>.pub（PKIX PEM）",
		Long: "生成 iam 用户令牌签名密钥（配置为 jwt.active + jwt.keys.<kid>）或服务内部令牌密钥（iam 只登记公钥）。\n" +
			"iotctl 只写文件，不保存也不使用私钥；kid 只允许 1～32 位小写字母与数字。",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			kp, err := jwtkeys.WriteKeyPair(j.dir, kid, force)
			if err != nil {
				return err
			}
			return printf(cmd.OutOrStdout(), "密钥对已生成：kid=%s，私钥 %s（0600），公钥 %s\n",
				kid, kp.PrivateKeyFile, kp.PublicKeyFile)
		},
	}
	keypairCmd.Flags().StringVar(&kid, "kid", "", "密钥 ID（必填，^[a-z0-9]{1,32}$）")
	keypairCmd.Flags().BoolVar(&force, "force", false, "覆盖已有的同名密钥文件（使用旧密钥的签发方与校验方须同步更新，慎用）")
	return keypairCmd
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
