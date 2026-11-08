package cli

import (
	"errors"
	"fmt"
	"path/filepath"

	"github.com/spf13/cobra"

	"github.com/dengxinlin/iot-platform/apps/iotctl/internal/config"
	"github.com/dengxinlin/iot-platform/apps/iotctl/internal/kek"
	"github.com/dengxinlin/iot-platform/apps/iotctl/internal/pki"
	"github.com/dengxinlin/iot-platform/pkg/crypto"
)

func (a *app) kekCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "kek",
		Short: "密钥加密密钥（KEK）的初始化、轮换、退役与 Rewrap（提供方由配置 kms.provider 决定）",
	}
	cmd.AddCommand(a.kekInitCommand(), a.kekRotateCommand(), a.kekRetireCommand(), a.kekRewrapCommand())
	return cmd
}

// kekProvider 加载配置并返回 KMS 提供方；本地提供方在生产环境被拒绝。
func (a *app) kekProvider(cmd *cobra.Command) (config.Config, error) {
	cfg, err := a.loadConfig(cmd)
	if err != nil {
		return cfg, err
	}
	switch cfg.KMS.Provider {
	case crypto.KMSProviderLocal:
		if cfg.IsProd() {
			return cfg, config.ErrLocalKEKInProd
		}
	case crypto.KMSProviderTransit:
		if err := cfg.KMS.Validate(cfg.IsProd()); err != nil {
			return cfg, err
		}
	default:
		return cfg, fmt.Errorf("未知的 KMS 提供方 %q", cfg.KMS.Provider)
	}
	return cfg, nil
}

func requireDir(dir string) error {
	if dir == "" {
		return errors.New("本地 KEK 需要用 --dir 指定输出目录")
	}
	return nil
}

func (a *app) kekInitCommand() *cobra.Command {
	var (
		dir   string
		force bool
	)
	cmd := &cobra.Command{
		Use:   "init",
		Short: "初始化 KEK：local 生成 kek.keys（0600）与 kek.primary；transit 确保 derived 密钥存在",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := a.kekProvider(cmd)
			if err != nil {
				return err
			}
			out := cmd.OutOrStdout()
			if cfg.KMS.Provider == crypto.KMSProviderTransit {
				t, err := a.deps.NewTransit(cfg.KMS.Transit)
				if err != nil {
					return err
				}
				v, err := kek.InitTransit(cmd.Context(), t)
				if err != nil {
					return err
				}
				return printf(out, "Transit KEK %s 已就绪，当前版本 %d\n", cfg.KMS.Transit.KeyName, v)
			}
			if err := requireDir(dir); err != nil {
				return err
			}
			v, err := kek.InitLocal(dir, force)
			if err != nil {
				return err
			}
			return printLocalKEK(cmd, dir, "本地 KEK 已初始化", v)
		},
	}
	cmd.Flags().StringVar(&dir, "dir", "", "本地 KEK 的输出目录（provider=local 时必填）")
	cmd.Flags().BoolVar(&force, "force", false, "覆盖已有的本地 KEK（旧 KEK 加密的数据将无法解密，慎用）")
	return cmd
}

func printLocalKEK(cmd *cobra.Command, dir, title string, primary uint32) error {
	return printf(cmd.OutOrStdout(),
		"%s：主版本 %d\n  密钥环（秘密，0600）：%s → 经 IOT_<SVC>_KMS__LOCAL__KEYS_FILE 注入\n"+
			"  主版本号：%s → 经 IOT_<SVC>_KMS__LOCAL__PRIMARY_FILE 注入\n",
		title, primary, filepath.Join(dir, kek.KeysFile), filepath.Join(dir, kek.PrimaryFile))
}

func (a *app) kekRotateCommand() *cobra.Command {
	var dir string
	cmd := &cobra.Command{
		Use:   "rotate",
		Short: "轮换 KEK：生成新版本并设为主版本，旧版本保留用于解密；之后执行 kek rewrap",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := a.kekProvider(cmd)
			if err != nil {
				return err
			}
			if cfg.KMS.Provider == crypto.KMSProviderTransit {
				t, err := a.deps.NewTransit(cfg.KMS.Transit)
				if err != nil {
					return err
				}
				v, err := kek.RotateTransit(cmd.Context(), t)
				if err != nil {
					return err
				}
				return printf(cmd.OutOrStdout(), "Transit KEK %s 已轮换，当前版本 %d；请执行 iotctl kek rewrap\n",
					cfg.KMS.Transit.KeyName, v)
			}
			if err := requireDir(dir); err != nil {
				return err
			}
			v, err := kek.RotateLocal(dir)
			if err != nil {
				return err
			}
			return printLocalKEK(cmd, dir, "本地 KEK 已轮换（重启服务加载新密钥环后执行 iotctl kek rewrap）", v)
		},
	}
	cmd.Flags().StringVar(&dir, "dir", "", "本地 KEK 所在目录（provider=local 时必填）")
	return cmd
}

func (a *app) kekRetireCommand() *cobra.Command {
	var (
		dir     string
		version uint32
		pkiDirs []string
		yes     bool
	)
	cmd := &cobra.Command{
		Use: "retire",
		Short: "从本地密钥环移除旧版本（仅 local）：先检查 --pki-dir 中的 wrapped DEK 已全部 Rewrap，" +
			"或用 --yes 确认已人工核对",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := a.kekProvider(cmd)
			if err != nil {
				return err
			}
			if cfg.KMS.Provider != crypto.KMSProviderLocal {
				return errors.New("kms.provider=transit 时旧版本由 OpenBao 的 min_decryption_version 管理，不支持 retire")
			}
			if err := requireDir(dir); err != nil {
				return err
			}
			if version == 0 {
				return errors.New("请用 --version 指定要移除的版本")
			}
			if err := checkDEKsRewrapped(pkiDirs, version, yes); err != nil {
				return err
			}
			if err := kek.RetireLocal(dir, version); err != nil {
				return err
			}
			return printf(cmd.OutOrStdout(), "已从本地密钥环移除版本 %d\n", version)
		},
	}
	cmd.Flags().StringVar(&dir, "dir", "", "本地 KEK 所在目录")
	cmd.Flags().Uint32Var(&version, "version", 0, "要移除的版本号")
	cmd.Flags().StringArrayVar(&pkiDirs, "pki-dir", nil, "检查该平台 CA 目录的 dek-store.json 中没有仍由该版本包裹的 DEK（可重复）")
	cmd.Flags().BoolVar(&yes, "yes", false, "确认使用该 KEK 版本的全部数据密钥（含各服务库中的）已 Rewrap")
	return cmd
}

// checkDEKsRewrapped 确认移除 KEK 版本不会让数据密钥永久无法解密：逐个检查 pkiDirs 的 dek-store.json；
// 未指定任何目录时必须显式 --yes。
func checkDEKsRewrapped(pkiDirs []string, version uint32, yes bool) error {
	if len(pkiDirs) == 0 && !yes {
		return fmt.Errorf("移除后仍由 KEK v%d 包裹的数据密钥将永久无法解密：请用 --pki-dir 指定平台 CA 目录以自动检查，"+
			"或在确认全部数据密钥已 Rewrap 后加 --yes", version)
	}
	for _, d := range pkiDirs {
		n, err := pki.WrappedDEKCount(d, version)
		if err != nil {
			return err
		}
		if n > 0 {
			return fmt.Errorf("%s 中仍有 %d 个数据密钥由 KEK v%d 包裹，请先执行 iotctl kek rewrap --pki-dir %s",
				filepath.Join(d, pki.DEKStoreFile), n, version, d)
		}
	}
	return nil
}

func (a *app) kekRewrapCommand() *cobra.Command {
	var pkiDir string
	cmd := &cobra.Command{
		Use:   "rewrap",
		Short: "把平台 CA 密钥库（dek-store.json）中的 wrapped DEK 升级到当前 KEK 版本（使用配置中的 kms）",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if pkiDir == "" {
				return errors.New("请用 --pki-dir 指定平台 CA 目录")
			}
			kms, err := a.kms(cmd)
			if err != nil {
				return err
			}
			n, err := pki.NewManager(pkiDir, kms, a.deps.Clock).Rewrap(cmd.Context())
			if err != nil {
				return err
			}
			return printf(cmd.OutOrStdout(), "已 Rewrap %d 个数据密钥\n", n)
		},
	}
	cmd.Flags().StringVar(&pkiDir, "pki-dir", "", "平台 CA 目录（ca init 的输出目录）")
	return cmd
}

// kms 按配置创建 KMS（生产环境禁止本地 KEK）。
func (a *app) kms(cmd *cobra.Command) (crypto.KMS, error) {
	cfg, err := a.loadConfig(cmd)
	if err != nil {
		return nil, err
	}
	if err := cfg.KMS.Validate(cfg.IsProd()); err != nil {
		return nil, err
	}
	return a.deps.NewKMS(cfg.KMS)
}
