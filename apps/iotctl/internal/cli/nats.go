package cli

import (
	"errors"
	"fmt"
	"strings"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/spf13/cobra"

	"github.com/linxin2429/Starling/apps/iotctl/internal/config"
	"github.com/linxin2429/Starling/apps/iotctl/internal/natsinit"
)

// 副本数默认值（MQ-07）：生产 3，其余环境 1。
const (
	natsDevReplicas  = 1
	natsProdReplicas = 3
)

// natsCmd 是 nats 子命令共享的状态。
type natsCmd struct{ a *app }

func (a *app) natsCommand() *cobra.Command {
	n := &natsCmd{a: a}
	cmd := &cobra.Command{
		Use:   "nats",
		Short: "NATS JetStream 部署初始化：标准业务流与选主租约 bucket",
	}
	cmd.AddCommand(n.initCommand(), n.statusCommand(), n.guardCommand(), n.telemetryCommand())
	return cmd
}

// loadConfig 加载配置并校验 nats 管理连接段。
func (n *natsCmd) loadConfig(cmd *cobra.Command) (config.Config, error) {
	cfg, err := n.a.loadConfig(cmd)
	if err != nil {
		return config.Config{}, err
	}
	if err := cfg.NATS.Validate(); err != nil {
		return config.Config{}, fmt.Errorf("nats 配置非法: %w", err)
	}
	if err := streamPlan(cfg).Validate(); err != nil {
		return config.Config{}, err
	}
	return cfg, nil
}

func streamPlan(cfg config.Config) natsinit.Plan {
	replicas := natsDevReplicas
	if cfg.IsProd() || (cfg.P3.SourceEpoch != "" && cfg.StrictSecrets()) {
		replicas = natsProdReplicas
	}
	return natsinit.Plan{
		P3:                  cfg.P3,
		Telemetry:           cfg.Telemetry,
		Replicas:            replicas,
		Partitions:          cfg.NATS.Partitions,
		BudgetBytes:         cfg.StreamBudgetBytes,
		DomainMaxBytes:      cfg.DomainMaxBytes,
		AuditMaxBytes:       cfg.AuditMaxBytes,
		DLQMaxBytes:         cfg.DLQMaxBytes,
		TasksMaxBytes:       cfg.TasksMaxBytes,
		EventsMaxBytes:      cfg.EventsMaxBytes,
		UplinkMaxBytes:      cfg.UplinkMaxBytes,
		TraceMaxBytes:       cfg.TraceMaxBytes,
		TimersMaxBytes:      cfg.TimersMaxBytes,
		ScriptRetryMaxBytes: cfg.ScriptRetryMaxBytes,
	}
}

// connect 建立管理连接执行 fn；连接关闭失败一并返回。
func (n *natsCmd) connect(cmd *cobra.Command, cfg config.Config, fn func(js jetstream.JetStream) error) (err error) {
	js, closeFn, err := n.a.deps.ConnectNATS(cmd.Context(), cfg.NATS)
	if err != nil {
		return err
	}
	defer func() {
		if cerr := closeFn(cmd.Context()); cerr != nil {
			err = errors.Join(err, fmt.Errorf("关闭 NATS 连接: %w", cerr))
		}
	}()
	return fn(js)
}

// exec 在管理连接上执行 fn 并输出每个资源的结果。
func (n *natsCmd) exec(cmd *cobra.Command, cfg config.Config,
	fn func(js jetstream.JetStream) ([]natsinit.Result, error),
) error {
	return n.connect(cmd, cfg, func(js jetstream.JetStream) error {
		results, err := fn(js)
		for _, r := range results {
			status := "就绪"
			if r.Err != nil {
				status = "失败（原因见错误输出）"
			} else if r.MaxBytes > 0 {
				status += fmt.Sprintf(" MaxBytes=%d subjects=%s", r.MaxBytes, strings.Join(r.Subjects, ","))
			}
			if perr := printf(cmd.OutOrStdout(), "  %-6s %-12s %s\n", r.Kind, r.Name, status); perr != nil {
				return fmt.Errorf("输出结果: %w", perr)
			}
		}
		return err
	})
}

func (n *natsCmd) initCommand() *cobra.Command {
	var replicas int
	cmd := &cobra.Command{
		Use:   "init",
		Short: "幂等创建或更新标准 stream，并预建选主租约 bucket（已存在的 bucket 只校验）",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := n.loadConfig(cmd)
			if err != nil {
				return err
			}
			r, err := chosenReplicas(cmd, cfg, replicas)
			if err != nil {
				return err
			}
			if err := printf(cmd.OutOrStdout(), "NATS JetStream 初始化（副本数 %d）\n", r); err != nil {
				return err
			}
			return n.exec(cmd, cfg, func(js jetstream.JetStream) ([]natsinit.Result, error) {
				plan := streamPlan(cfg)
				plan.Clock = n.a.deps.Clock
				return natsinit.Init(cmd.Context(), js, r, plan)
			})
		},
	}
	cmd.Flags().IntVar(&replicas, "replicas", 0,
		fmt.Sprintf("副本数（1～%d）；未指定时 env=prod 为 %d，其余为 %d", natsinit.MaxReplicas, natsProdReplicas, natsDevReplicas))
	return cmd
}

func (n *natsCmd) statusCommand() *cobra.Command {
	var replicas int
	cmd := &cobra.Command{
		Use:   "status",
		Short: "校验标准 stream 与选主租约 bucket 存在且关键参数一致（不修改），不一致时退出码非 0",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := n.loadConfig(cmd)
			if err != nil {
				return err
			}
			if err := printf(cmd.OutOrStdout(), "NATS JetStream 资源校验\n"); err != nil {
				return err
			}
			return n.exec(cmd, cfg, func(js jetstream.JetStream) ([]natsinit.Result, error) {
				plan := streamPlan(cfg)
				r, err := chosenReplicas(cmd, cfg, replicas)
				if err != nil {
					return nil, err
				}
				plan.Replicas = r
				return natsinit.Status(cmd.Context(), js, plan)
			})
		},
	}
	cmd.Flags().IntVar(&replicas, "replicas", 0, "期望的副本数，默认与 nats init 一致")
	return cmd
}

func chosenReplicas(cmd *cobra.Command, cfg config.Config, r int) (int, error) {
	if !cmd.Flags().Changed("replicas") {
		r = streamPlan(cfg).Replicas
	}
	if cfg.P3.SourceEpoch != "" && cfg.StrictSecrets() && r != natsProdReplicas {
		return 0, errors.New("P3 预发布和生产必须指定 3 副本")
	}
	return r, natsinit.ValidateReplicas(r)
}

func (n *natsCmd) guardCommand() *cobra.Command {
	var path string
	cmd := &cobra.Command{
		Use:   "guard-evidence --out FILE",
		Short: "在已审计的停写窗口读回全部分区的关闭边界，生成只读恢复证据",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := n.loadConfig(cmd)
			if err != nil {
				return err
			}
			if path == "" {
				return errors.New("请用 --out 指定新的证据文件")
			}
			return n.exec(cmd, cfg, func(js jetstream.JetStream) ([]natsinit.Result, error) {
				plan := streamPlan(cfg)
				plan.Clock = n.a.deps.Clock
				evidence, err := natsinit.ExportGuardEvidence(cmd.Context(), js, plan, path)
				if err != nil {
					return nil, err
				}
				return nil, printf(cmd.OutOrStdout(),
					"边界证据 source_epoch=%s partitions=%d guard_last_seq=%d captured_at=%s\n",
					plan.P3.SourceEpoch, len(evidence.Guards), evidence.GuardStream.LastSeq, evidence.CapturedAt)
			})
		},
	}
	cmd.Flags().StringVar(&path, "out", "", "新证据文件路径，已存在时拒绝覆盖")
	return cmd
}
