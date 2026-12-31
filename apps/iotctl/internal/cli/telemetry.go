package cli

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/spf13/cobra"

	"github.com/linxin2429/Starling/apps/iotctl/internal/natsinit"
)

// telemetryCommand 登记和切换遥测日志（遥测日志设计第 11 节）。会改变状态的子命令默认只预览，加 --execute 才执行。
func (n *natsCmd) telemetryCommand() *cobra.Command {
	cmd := &cobra.Command{
		Use:   "telemetry",
		Short: "遥测日志：登记读者、查看进度、按分区打开或关闭",
	}
	cmd.AddCommand(n.telemetryStatus(), n.telemetryRegister(), n.telemetryBootstrap(),
		n.telemetrySwitch(true), n.telemetrySwitch(false), n.telemetryRemove())
	return cmd
}

func (n *natsCmd) telemetryBootstrap() *cobra.Command {
	var execute bool
	cmd := &cobra.Command{
		Use:   "bootstrap --execute",
		Short: "首次登记读者并在就绪后打开所有分区，保留已设置的开关",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if !execute {
				return errors.New("请确认所有服务版本均支持遥测日志，再加 --execute 引导")
			}
			cfg, err := n.loadConfig(cmd)
			if err != nil {
				return err
			}
			if !cfg.Telemetry.Enabled {
				return printf(cmd.OutOrStdout(), "部署配置未启用遥测日志，跳过引导\n")
			}
			return n.connect(cmd, cfg, func(js jetstream.JetStream) error {
				plan := streamPlan(cfg)
				plan.Clock = n.a.deps.Clock
				ctx, cancel := context.WithTimeout(cmd.Context(), 2*time.Minute)
				defer cancel()
				enabled, err := natsinit.BootstrapTelemetry(ctx, js, plan)
				if err != nil {
					return err
				}
				return printf(cmd.OutOrStdout(), "遥测日志已打开分区：%s\n", partitionList(enabled))
			})
		},
	}
	executeFlag(cmd, &execute, "确认各服务版本后执行首次引导")
	return cmd
}

func (n *natsCmd) telemetryRun(
	cmd *cobra.Command, fn func(js jetstream.JetStream, plan natsinit.Plan) error,
) error {
	cfg, err := n.loadConfig(cmd)
	if err != nil {
		return err
	}
	return n.connect(cmd, cfg, func(js jetstream.JetStream) error { return fn(js, streamPlan(cfg)) })
}

func (n *natsCmd) telemetryStatus() *cobra.Command {
	var drained bool
	cmd := &cobra.Command{
		Use:   "status",
		Short: "输出登记、开关与各分区进度（不修改）",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return n.telemetryRun(cmd, func(js jetstream.JetStream, plan natsinit.Plan) error {
				r, err := natsinit.TelemetryStatus(cmd.Context(), js, plan)
				if err != nil {
					return err
				}
				if err := printTelemetry(cmd, &r); err != nil {
					return fmt.Errorf("输出结果: %w", err)
				}
				if drained {
					return r.Drained()
				}
				return nil
			})
		},
	}
	cmd.Flags().BoolVar(&drained, "require-drained", false,
		"开关已关闭且两级日志、重试流全部处理完时才返回 0，更换来源代或停用前使用")
	return cmd
}

func printTelemetry(cmd *cobra.Command, r *natsinit.TelemetryReport) error {
	var b strings.Builder
	fmt.Fprintf(&b, "遥测日志 source_epoch=%s\n", r.Epoch)
	fmt.Fprintf(&b, "  读者   %s\n", orNone(strings.Join(r.Readers, ",")))
	fmt.Fprintf(&b, "  已打开 %s\n", partitionList(r.Enabled))
	fmt.Fprintf(&b, "  重试   %d 条\n", r.RetryMessages)
	for i := range r.Partitions {
		t := &r.Partitions[i]
		state := "关闭"
		if t.Enabled {
			state = "打开"
		}
		fmt.Fprintf(&b, "  分区 %-3d %s 原始 %d～%d 来源位置 %s 待处理 %d；标准化 %d～%d\n", t.Partition, state,
			t.RawFirst, t.RawLast, t.Source, t.RawPending(), t.LogFirst, t.LogLast)
		for _, name := range r.Readers {
			at := t.Readers[name]
			served := ""
			if !at.Served {
				served = "（尚未开始处理）"
			}
			fmt.Fprintf(&b, "           %-22s 位置 %d 待处理 %d%s\n", name, at.Sequence, t.ReaderPending(name), served)
		}
	}
	if r.NotReady == nil {
		b.WriteString("  可以打开开关\n")
	} else {
		fmt.Fprintf(&b, "  不能打开开关：\n    %s\n", strings.ReplaceAll(r.NotReady.Error(), "\n", "\n    "))
	}
	return printf(cmd.OutOrStdout(), "%s", b.String())
}

func orNone(s string) string {
	if s == "" {
		return "无"
	}
	return s
}

func partitionList(list []int) string {
	return orNone(strings.Trim(strings.ReplaceAll(fmt.Sprint(list), " ", ","), "[]"))
}

func (n *natsCmd) telemetryRegister() *cobra.Command {
	var execute bool
	cmd := &cobra.Command{
		Use:   "register",
		Short: "核对部署身份后登记三个读者，加 --execute 才执行",
		Long: "把 data-writer-tdengine、data-writer-latest 和 rule-eval 加入读者名单，各服务随后在自己的数据库中登记起点。\n" +
			"执行前须确认所有 processor、data-writer、data-api 和 rule-eval 副本都已升级并启用遥测日志。\n" +
			"登记之后不能回退到不认识遥测日志的版本，除非排空并更换来源代。",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return n.telemetryRun(cmd, func(js jetstream.JetStream, plan natsinit.Plan) error {
				missing, err := natsinit.RegisterTelemetry(cmd.Context(), js, plan, execute)
				if err != nil {
					return err
				}
				return printf(cmd.OutOrStdout(), "%s 登记读者：%s\n", mode(execute), orNone(strings.Join(missing, ",")))
			})
		},
	}
	executeFlag(cmd, &execute, "确认各服务版本后执行登记")
	return cmd
}

func (n *natsCmd) telemetrySwitch(open bool) *cobra.Command {
	var partitions []int
	var all, execute bool
	use, short := "close", "关闭指定分区，新上报回到 UPLINK，日志中剩余的数据继续处理，加 --execute 才执行"
	if open {
		use, short = "open", "打开指定分区，常规遥测改走遥测日志，条件不满足时拒绝，加 --execute 才执行"
	}
	cmd := &cobra.Command{
		Use:   use + " (--partitions <分区>[,<分区>] | --all)",
		Short: short,
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if all == (len(partitions) > 0) {
				return errors.New("请用 --partitions 指定分区，或用 --all 选择全部分区")
			}
			return n.telemetryRun(cmd, func(js jetstream.JetStream, plan natsinit.Plan) error {
				chosen := partitions
				if all {
					chosen = make([]int, plan.Partitions)
					for p := range chosen {
						chosen[p] = p
					}
				}
				before, after, err := natsinit.SwitchTelemetry(cmd.Context(), js, plan, chosen, open, execute)
				if err != nil {
					return err
				}
				if slices.Equal(before, after) {
					return printf(cmd.OutOrStdout(), "%s 没有变化，已打开 %s\n", mode(execute), partitionList(after))
				}
				return printf(cmd.OutOrStdout(), "%s 已打开的分区：%s → %s\n",
					mode(execute), partitionList(before), partitionList(after))
			})
		},
	}
	f := cmd.Flags()
	f.IntSliceVar(&partitions, "partitions", nil, "分区号，多个分区用逗号分隔")
	f.BoolVar(&all, "all", false, "全部分区")
	executeFlag(cmd, &execute, "执行切换，接入节点在数秒内生效")
	return cmd
}

func (n *natsCmd) telemetryRemove() *cobra.Command {
	var name string
	var execute bool
	cmd := &cobra.Command{
		Use:   "remove-reader --reader <读者>",
		Short: "把已停用的读者移出名单，它没有处理的数据会被裁剪，加 --execute 才执行",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			if name == "" {
				return errors.New("请用 --reader 指定读者")
			}
			return n.telemetryRun(cmd, func(js jetstream.JetStream, plan natsinit.Plan) error {
				pending, err := natsinit.RemoveTelemetryReader(cmd.Context(), js, plan, name, execute)
				if err != nil {
					return err
				}
				return printf(cmd.OutOrStdout(), "%s 移除读者 %s，它有 %d 帧没有处理\n", mode(execute), name, pending)
			})
		},
	}
	cmd.Flags().StringVar(&name, "reader", "", "读者名")
	executeFlag(cmd, &execute, "确认该读者的全部副本已停止后执行")
	return cmd
}

func executeFlag(cmd *cobra.Command, v *bool, usage string) {
	cmd.Flags().BoolVar(v, "execute", false, usage)
}

func mode(execute bool) string {
	if execute {
		return "已执行"
	}
	return "预览（加 --execute 执行）"
}
