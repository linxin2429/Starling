package cli

import (
	"errors"
	"time"

	"github.com/spf13/cobra"

	"github.com/dengxinlin/iot-platform/apps/iotctl/internal/healthcheck"
	"github.com/dengxinlin/iot-platform/apps/iotctl/internal/migrate"
	"github.com/dengxinlin/iot-platform/apps/iotctl/internal/seed"
)

func (a *app) seedCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "seed",
		Short: "种子数据：按依赖顺序执行已注册的幂等步骤",
	}
	list := &cobra.Command{
		Use:   "list",
		Short: "列出已注册的步骤",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			reg, err := seed.NewRegistry(a.deps.SeedSteps...)
			if err != nil {
				return err
			}
			steps := reg.Steps()
			if len(steps) == 0 {
				return printf(cmd.OutOrStdout(), "没有已注册的种子步骤\n")
			}
			for _, s := range steps {
				err := printf(cmd.OutOrStdout(), "%-24s %s  依赖：%v\n", s.Name(), s.Description(), s.DependsOn())
				if err != nil {
					return err
				}
			}
			return nil
		},
	}
	cmd.AddCommand(list, a.seedRunCommand())
	return cmd
}

func (a *app) seedRunCommand() *cobra.Command {
	var (
		only, skip []string
		dryRun     bool
	)
	cmd := &cobra.Command{
		Use:   "run",
		Short: "执行种子步骤（--only 自动带上依赖）",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			reg, err := seed.NewRegistry(a.deps.SeedSteps...)
			if err != nil {
				return err
			}
			cfg, err := a.loadConfig(cmd)
			if err != nil {
				return err
			}
			plan, err := reg.Plan(only, skip)
			if err != nil {
				return err
			}
			out := cmd.OutOrStdout()
			if len(plan) == 0 {
				return printf(out, "没有需要执行的种子步骤\n")
			}
			env := &seed.Env{Config: cfg, Out: out, DryRun: dryRun, Clock: a.deps.Clock}
			results, runErr := seed.Run(cmd.Context(), plan, env)
			for _, r := range results {
				status := "ok"
				if r.Err != nil {
					status = "失败"
				}
				err := printf(out, "%-24s %-4s %s\n", r.Name, status, r.Duration.Round(time.Millisecond))
				if err != nil {
					return err
				}
			}
			return runErr
		},
	}
	cmd.Flags().StringSliceVar(&only, "only", nil, "只执行这些步骤（及其依赖）")
	cmd.Flags().StringSliceVar(&skip, "skip", nil, "跳过这些步骤（不能是其他已选步骤的依赖）")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "只输出计划，不产生副作用")
	return cmd
}

func (a *app) healthCommand() *cobra.Command {
	var (
		wait, interval time.Duration
		asJSON         bool
	)
	cmd := &cobra.Command{
		Use:   "health",
		Short: "探测服务 /readyz 与 PostgreSQL / Valkey / NATS / TDengine / HTTP 依赖（任一失败则退出码非 0）",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := a.loadConfig(cmd)
			if err != nil {
				return err
			}
			if err := cfg.Health.Validate(); err != nil {
				return err
			}
			if interval <= 0 {
				return errors.New("--interval 必须为正数")
			}
			client := a.deps.HTTPClient
			if client == nil {
				client = healthcheck.NewHTTPClient(cfg.Health.Timeout)
			}
			res, err := healthcheck.Run(cmd.Context(), healthcheck.Checkers(cfg.Health, client),
				cfg.Health.Timeout, wait, interval, a.deps.Clock)
			if err != nil {
				return err
			}
			if err := printHealth(cmd, res, asJSON); err != nil {
				return err
			}
			if !res.Report.Up() {
				return errors.New("健康检查未通过")
			}
			return nil
		},
	}
	cmd.Flags().DurationVar(&wait, "wait", 0, "等待全部健康的最长时间（0 表示只检查一次）")
	cmd.Flags().DurationVar(&interval, "interval", 2*time.Second, "--wait 时的重试间隔")
	cmd.Flags().BoolVar(&asJSON, "json", false, "以 JSON 输出")
	return cmd
}

func printHealth(cmd *cobra.Command, res healthcheck.Result, asJSON bool) error {
	out := cmd.OutOrStdout()
	if asJSON {
		return writeJSON(out, res.Report)
	}
	for _, name := range healthcheck.SortedNames(res.Report) {
		r := res.Report.Checks[name]
		if err := printf(out, "%-4s %-32s %-8s %s\n", r.Status, name, r.Duration, r.Error); err != nil {
			return err
		}
	}
	return printf(out, "整体：%s（%d 轮）\n", res.Report.Status, res.Attempts)
}

func (a *app) migrateCommand() *cobra.Command {
	var (
		binDir, configDir string
		dryRun            bool
	)
	cmd := &cobra.Command{
		Use:   "migrate {<服务>|all} <迁移参数…>",
		Short: "透传到服务二进制的 migrate 子命令，如 iotctl migrate device up、iotctl migrate all status",
		Args:  cobra.MinimumNArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := a.loadConfig(cmd)
			if err != nil {
				return err
			}
			mc := cfg.Migrate
			if binDir != "" {
				mc.BinDir = binDir
			}
			if configDir != "" {
				mc.ConfigDir = configDir
			}
			r := migrate.NewRunner(mc, cmd.OutOrStdout(), cmd.ErrOrStderr())
			service, rest := args[0], args[1:]
			if dryRun {
				return a.migrateDryRun(cmd, r, mc, service, rest)
			}
			if service == "all" {
				return r.RunAll(cmd.Context(), rest)
			}
			return r.Run(cmd.Context(), service, rest)
		},
	}
	// 服务名之后的参数（含 --to 等）原样透传给服务
	cmd.Flags().SetInterspersed(false)
	cmd.Flags().StringVar(&binDir, "bin-dir", "", "服务二进制目录（覆盖 migrate.bin_dir）")
	cmd.Flags().StringVar(&configDir, "config-dir", "", "服务配置目录（覆盖 migrate.config_dir）")
	cmd.Flags().BoolVar(&dryRun, "dry-run", false, "只输出将要执行的命令")
	return cmd
}

func (a *app) migrateDryRun(cmd *cobra.Command, r *migrate.Runner, mc migrate.Config, service string,
	args []string,
) error {
	services := []string{service}
	if service == "all" {
		if len(mc.Services) == 0 {
			return errors.New("migrate: 未配置 migrate.services")
		}
		services = mc.Services
	}
	for _, svc := range services {
		bin, argv, err := r.Command(svc, args)
		if err != nil {
			return err
		}
		if err := printf(cmd.OutOrStdout(), "%s %v\n", bin, argv); err != nil {
			return err
		}
	}
	return nil
}
