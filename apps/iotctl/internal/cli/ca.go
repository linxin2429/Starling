package cli

import (
	"errors"
	"fmt"
	"time"

	"github.com/spf13/cobra"

	"github.com/dengxinlin/iot-platform/apps/iotctl/internal/pki"
)

// day 是有效期参数的单位。
const day = 24 * time.Hour

// caCmd 是 ca 子命令共享的状态。
type caCmd struct {
	a                *app
	dir              string
	opts             pki.Options
	rootDays         int
	intermediateDays int
}

func (a *app) caCommand() *cobra.Command {
	c := &caCmd{a: a, opts: pki.DefaultOptions()}
	cmd := &cobra.Command{
		Use:   "ca",
		Short: "平台根 CA / 中间 CA：初始化、轮换、退役、校验（私钥经 KMS 信封加密落盘）",
		PersistentPreRunE: func(*cobra.Command, []string) error {
			if c.dir == "" {
				return errors.New("请用 --dir 指定平台 CA 目录")
			}
			return nil
		},
	}
	cmd.PersistentFlags().StringVar(&c.dir, "dir", "", "平台 CA 目录（sealed 私钥与 dek-store.json 为 0600）")
	cmd.AddCommand(c.initCommand(), c.rotateCommand(), c.retireCommand(), c.verifyCommand(), c.statusCommand())
	return cmd
}

// addOptionFlags 注册证书主题与有效期参数。
func (c *caCmd) addOptionFlags(cmd *cobra.Command) {
	d := pki.DefaultOptions()
	cmd.Flags().StringVar(&c.opts.Organization, "org", d.Organization, "证书主题的组织名")
	cmd.Flags().StringVar(&c.opts.RootCommonName, "root-cn", d.RootCommonName, "根 CA 通用名前缀（自动追加代数，如 G1）")
	cmd.Flags().StringVar(&c.opts.IntermediateCommonName, "intermediate-cn", d.IntermediateCommonName, "中间 CA 通用名前缀")
	cmd.Flags().IntVar(&c.rootDays, "root-days", int(d.RootValidity/day), "根 CA 有效期（天）")
	cmd.Flags().IntVar(&c.intermediateDays, "intermediate-days", int(d.IntermediateValidity/day), "中间 CA 有效期（天）")
}

func (c *caCmd) options() pki.Options {
	o := c.opts
	o.RootValidity = time.Duration(c.rootDays) * day
	o.IntermediateValidity = time.Duration(c.intermediateDays) * day
	return o
}

// manager 创建带 KMS 的管理器。
func (c *caCmd) manager(cmd *cobra.Command) (*pki.Manager, error) {
	kms, err := c.a.kms(cmd)
	if err != nil {
		return nil, err
	}
	return pki.NewManager(c.dir, kms, c.a.deps.Clock), nil
}

func (c *caCmd) initCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "init",
		Short: "生成第一代根 CA 与中间 CA",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			m, err := c.manager(cmd)
			if err != nil {
				return err
			}
			man, err := m.Init(cmd.Context(), c.options())
			if err != nil {
				return err
			}
			return printCAs(cmd, man)
		},
	}
	c.addOptionFlags(cmd)
	return cmd
}

func (c *caCmd) rotateCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:       "rotate {intermediate|root}",
		Short:     "轮换中间 CA（由当前根签发），或轮换根 CA（旧根交叉签名，并签发新中间 CA）",
		Args:      cobra.MatchAll(cobra.ExactArgs(1), cobra.OnlyValidArgs),
		ValidArgs: []string{pki.KindIntermediate, pki.KindRoot},
		RunE: func(cmd *cobra.Command, args []string) error {
			m, err := c.manager(cmd)
			if err != nil {
				return err
			}
			if args[0] == pki.KindIntermediate {
				if _, err := m.RotateIntermediate(cmd.Context(), c.options()); err != nil {
					return err
				}
			} else if _, _, err := m.RotateRoot(cmd.Context(), c.options()); err != nil {
				return err
			}
			man, err := m.Load()
			if err != nil {
				return err
			}
			return printCAs(cmd, man)
		},
	}
	c.addOptionFlags(cmd)
	return cmd
}

func (c *caCmd) retireCommand() *cobra.Command {
	var id string
	cmd := &cobra.Command{
		Use:   "retire",
		Short: "把 previous 状态的 CA 移出信任库（其签发的证书全部过期或已替换后执行）",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if id == "" {
				return errors.New("请用 --id 指定 CA")
			}
			m := pki.NewManager(c.dir, nil, c.a.deps.Clock)
			if err := m.Retire(id); err != nil {
				return err
			}
			return printf(cmd.OutOrStdout(), "CA %s 已退役，信任库已更新\n", id)
		},
	}
	cmd.Flags().StringVar(&id, "id", "", "CA ID（见 ca status）")
	return cmd
}

func (c *caCmd) verifyCommand() *cobra.Command {
	var (
		warnDays int
		asJSON   bool
	)
	cmd := &cobra.Command{
		Use:   "verify",
		Short: "校验证书、私钥（只解密比对，不输出）、签发关系、证书链与有效期",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			m, err := c.manager(cmd)
			if err != nil {
				return err
			}
			rep, err := m.Verify(cmd.Context(), time.Duration(warnDays)*day)
			if err != nil {
				return err
			}
			if asJSON {
				if err := writeJSON(cmd.OutOrStdout(), rep); err != nil {
					return err
				}
			} else {
				for _, f := range rep.Findings {
					if err := printf(cmd.OutOrStdout(), "%-5s %-28s %s\n", f.Level, f.Target, f.Message); err != nil {
						return err
					}
				}
			}
			if !rep.OK() {
				return errors.New("平台 CA 校验未通过")
			}
			return nil
		},
	}
	cmd.Flags().IntVar(&warnDays, "warn-days", 180, "当前 CA 在多少天内到期时给出警告")
	cmd.Flags().BoolVar(&asJSON, "json", false, "以 JSON 输出")
	return cmd
}

func (c *caCmd) statusCommand() *cobra.Command {
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "status",
		Short: "列出各代 CA（只读清单，不需要 KMS）",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			man, err := pki.NewManager(c.dir, nil, c.a.deps.Clock).Load()
			if err != nil {
				return err
			}
			if asJSON {
				return writeJSON(cmd.OutOrStdout(), man)
			}
			return printCAs(cmd, man)
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, "以 JSON 输出")
	return cmd
}

// printCAs 输出 CA 列表（非秘密信息）。
func printCAs(cmd *cobra.Command, man *pki.Manifest) error {
	cas := pki.SortedCAs(man)
	for i := range cas {
		ca := &cas[i]
		line := fmt.Sprintf("%-12s G%-3d %-9s %s  %s  有效期至 %s  SHA-256 %s\n", ca.Kind, ca.Generation, ca.Status,
			ca.ID, ca.Subject, ca.NotAfter.Format(time.DateOnly), ca.FingerprintSHA256)
		if err := printf(cmd.OutOrStdout(), "%s", line); err != nil {
			return err
		}
	}
	for _, cc := range man.CrossCerts {
		if err := printf(cmd.OutOrStdout(), "cross        %s  有效期至 %s\n", cc.CertFile,
			cc.NotAfter.Format(time.DateOnly)); err != nil {
			return err
		}
	}
	return nil
}
