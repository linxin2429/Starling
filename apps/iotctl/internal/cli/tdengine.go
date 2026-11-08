package cli

import (
	"fmt"
	"strings"

	"github.com/spf13/cobra"

	"github.com/dengxinlin/iot-platform/apps/iotctl/internal/config"
	"github.com/dengxinlin/iot-platform/apps/iotctl/internal/tdinit"
	"github.com/dengxinlin/iot-platform/pkg/conf"
	"github.com/dengxinlin/iot-platform/pkg/tdx"
)

// tdCmd 是 tdengine 子命令共享的状态。
type tdCmd struct {
	a           *app
	profile     string
	replica     int
	vgroups     int
	cacheSizeMB int
	dbs         []string
}

// tdSecret 用于在生产环境检查 TDengine 管理口令（TD-53：拒绝默认口令 taosdata 等弱口令）。
type tdSecret struct {
	Password string `koanf:"tdengine.password" secret:""`
}

func (a *app) tdengineCommand() *cobra.Command {
	t := &tdCmd{a: a}
	cmd := &cobra.Command{
		Use:   "tdengine",
		Short: "TDengine 库的版本化初始化（TD-06～TD-09，计划版本 " + tdinit.PlanVersion + "）",
	}
	cmd.PersistentFlags().StringVar(&t.profile, "profile", "",
		"库参数 profile：dev（REPLICA 1）或 prod（REPLICA 3）；默认按配置 env 选择")
	cmd.PersistentFlags().IntVar(&t.replica, "replica", 0, "覆盖 profile 的副本数（1 或 3）")
	cmd.PersistentFlags().IntVar(&t.vgroups, "vgroups", 0, "每个库的 VGROUPS（0 表示 TDengine 默认值；按压测结果设置，TD-08）")
	cmd.PersistentFlags().IntVar(&t.cacheSizeMB, "cachesize", 0, "设备库每个 vnode 的 CACHESIZE（MB，0 表示默认值）")
	cmd.PersistentFlags().StringSliceVar(&t.dbs, "db", nil, "只处理指定的库（逗号分隔，默认计划中的全部库）")
	cmd.AddCommand(t.initCommand(), t.statusCommand())
	return cmd
}

// plan 按配置与参数生成库计划。
func (t *tdCmd) plan(cfg config.Config) ([]tdx.DatabaseOptions, tdinit.Profile, error) {
	name := t.profile
	if name == "" {
		name = "dev"
		if cfg.IsProd() {
			name = "prod"
		}
	}
	p, err := tdinit.ProfileByName(name)
	if err != nil {
		return nil, p, err
	}
	if t.replica != 0 {
		p.Replica = t.replica
	}
	p.VGroups, p.CacheSizeMB = t.vgroups, t.cacheSizeMB
	plan, err := tdinit.Filter(tdinit.Plan(p), t.dbs)
	return plan, p, err
}

// open 校验管理连接配置并打开 TDengine。
func (t *tdCmd) open(cmd *cobra.Command, cfg config.Config) (tdinit.Admin, func() error, error) {
	if err := cfg.TDengine.Validate(); err != nil {
		return nil, nil, err
	}
	if cfg.IsProd() {
		if err := conf.CheckSecrets(tdSecret{Password: cfg.TDengine.Password}, conf.SecretPolicy{}); err != nil {
			return nil, nil, err
		}
	}
	return t.a.deps.OpenTDengine(cmd.Context(), cfg.TDengine)
}

func (t *tdCmd) initCommand() *cobra.Command {
	var dryRun bool
	cmd := &cobra.Command{
		Use:   "init",
		Short: "幂等创建计划中的库；已存在的库不修改参数，只报告差异",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := t.a.loadConfig(cmd)
			if err != nil {
				return err
			}
			plan, p, err := t.plan(cfg)
			if err != nil {
				return err
			}
			out := cmd.OutOrStdout()
			if err := printf(out, "TDengine 库计划 %s（profile %s）\n", tdinit.PlanVersion, p.Name); err != nil {
				return err
			}
			if dryRun {
				for _, o := range plan {
					if err := printf(out, "  %s\n", tdinit.Describe(o)); err != nil {
						return err
					}
				}
				return nil
			}
			admin, closeFn, err := t.open(cmd, cfg)
			if err != nil {
				return err
			}
			defer func() { _ = closeFn() }()
			results, err := tdinit.Apply(cmd.Context(), admin, plan)
			if perr := printResults(cmd, results); perr != nil {
				return perr
			}
			return err
		},
	}
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "只输出建库语句，不连接 TDengine")
	return cmd
}

func (t *tdCmd) statusCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "status",
		Short: "比对计划与各库的当前参数",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := t.a.loadConfig(cmd)
			if err != nil {
				return err
			}
			plan, _, err := t.plan(cfg)
			if err != nil {
				return err
			}
			admin, closeFn, err := t.open(cmd, cfg)
			if err != nil {
				return err
			}
			defer func() { _ = closeFn() }()
			results, err := tdinit.Status(cmd.Context(), admin, plan)
			if perr := printResults(cmd, results); perr != nil {
				return perr
			}
			return err
		},
	}
}

func printResults(cmd *cobra.Command, results []tdinit.Result) error {
	for i := range results {
		r := &results[i]
		status := "一致"
		if len(r.Diffs) > 0 {
			status = "差异：" + strings.Join(r.Diffs, "；")
		}
		if err := printf(cmd.OutOrStdout(), "  %-11s %s\n", r.Name, status); err != nil {
			return fmt.Errorf("输出结果: %w", err)
		}
	}
	return nil
}
