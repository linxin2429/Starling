package server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/spf13/cobra"

	"github.com/linxin2429/Starling/pkg/cache"
	"github.com/linxin2429/Starling/services/apigw/conf"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
	"github.com/linxin2429/Starling/services/apigw/internal/data"
)

// errMissingConfigFlag 表示运维子命令没有挂在定义了 --config 的 apigw 根命令下。
var errMissingConfigFlag = errors.New("apigw: 缺少 --config 标志（运维子命令须挂在 apigw 根命令下）")

// configLoader 加载并校验配置（生产为 conf.LoadConfig，测试注入内存配置）。
type configLoader func(path string) (conf.Config, error)

// Commands 返回 apigw 的运维子命令：revocation reset-epoch（覆盖吊销表纪元，ADR-0031 约定 4）。
func Commands() []*cobra.Command {
	return revocationCommands(func(path string) (conf.Config, error) { return conf.LoadConfig(path) })
}

// revocationCommands 返回使用 load 加载配置的 revocation 子命令组。
func revocationCommands(load configLoader) []*cobra.Command {
	reset := &cobra.Command{
		Use:   "reset-epoch",
		Short: "覆盖吊销表纪元（全部用户令牌在恢复窗口内须刷新，AK 签名拒绝纪元之前的时间戳）",
		Long: "以 Valkey TIME 覆盖 iot:apigw:{rev}:epoch 并等待 WAITAOF 落盘。只在自动处置失败（如 DLQ 处置标记随进程重启丢失）" +
			"或回滚跨越纪元变更时使用；与 apigw serve 使用相同的配置，只连接 Valkey。",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			f := cmd.Flag("config")
			if f == nil {
				return errMissingConfigFlag
			}
			cfg, err := load(f.Value.String())
			if err != nil {
				return err
			}
			return resetEpoch(cmd.Context(), cmd.OutOrStdout(), &cfg)
		},
	}
	revocation := &cobra.Command{Use: "revocation", Short: "会话吊销表运维", Args: cobra.NoArgs}
	revocation.AddCommand(reset)
	return []*cobra.Command{revocation}
}

// resetEpoch 覆盖吊销表纪元（reason manual）并输出新纪元。运维子命令是独立进程，纪元写入计数不会出现在 apigw serve 的
// 指标中；执行记录以命令输出与运维工单为准。
func resetEpoch(ctx context.Context, out io.Writer, cfg *conf.Config) (err error) {
	client, err := cache.Open(stateWriterConfig(cfg), cache.WithName("valkey-state-writer"))
	if err != nil {
		return fmt.Errorf("apigw: 创建 Valkey 客户端: %w", err)
	}
	defer func() {
		if cerr := client.Close(); cerr != nil {
			err = errors.Join(err, fmt.Errorf("apigw: 关闭 Valkey 客户端: %w", cerr))
		}
	}()
	metrics, err := data.NewMetrics(prometheus.NewRegistry())
	if err != nil {
		return err
	}
	store, err := data.NewStateStore(client.UniversalClient, client.UniversalClient, metrics, stateStoreConfig(cfg))
	if err != nil {
		return err
	}
	epochs, err := biz.NewEpochs(store, metrics)
	if err != nil {
		return err
	}
	epoch, err := epochs.Reset(ctx, biz.EpochResetManual)
	if err != nil {
		return fmt.Errorf("apigw: %w", err)
	}
	_, err = fmt.Fprintf(out, "吊销表纪元已覆盖为 %s（%d）；%s 内签发早于纪元的用户令牌须刷新。\n",
		epoch.UTC().Format(time.RFC3339Nano), epoch.UnixMilli(), cfg.Revocation.EntryTTL)
	return err
}
