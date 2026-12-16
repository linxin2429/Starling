// Package cli 装配 iotctl 的 cobra 命令树。外部依赖（输出、时钟、KMS、TDengine、种子步骤等）经 Deps 注入，
// 便于测试替换；main 包只调用 Execute。
//
// 输出约定：命令结果写 stdout（只含版本号、kid、指纹、文件路径等非秘密信息），错误写 stderr；
// 任何私钥、keyring、口令都只写入权限为 0600 的文件，绝不打印。
package cli

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/spf13/cobra"

	"github.com/linxin2429/Starling/apps/iotctl/internal/config"
	"github.com/linxin2429/Starling/apps/iotctl/internal/kek"
	"github.com/linxin2429/Starling/apps/iotctl/internal/seed"
	"github.com/linxin2429/Starling/apps/iotctl/internal/tdinit"
	"github.com/linxin2429/Starling/pkg/buildinfo"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/tdx"
)

// Name 是程序名。
const Name = "iotctl"

// Deps 是命令树的外部依赖，零值字段使用默认实现。
type Deps struct {
	// Out、Err 为标准输出与标准错误。
	Out, Err io.Writer
	// Clock 为时钟。
	Clock clock.Clock
	// Environ 返回环境变量（KEY=VALUE），用于加载配置。
	Environ func() []string
	// NewKMS 按配置创建 KMS。
	NewKMS func(cfg crypto.KMSConfig) (crypto.KMS, error)
	// NewTransit 按配置创建 Transit KEK 管理客户端。
	NewTransit func(cfg crypto.TransitConfig) (kek.TransitAdmin, error)
	// OpenTDengine 打开 TDengine 管理连接，返回的关闭函数由调用方执行。
	OpenTDengine func(ctx context.Context, cfg tdx.Config) (tdinit.Admin, func() error, error)
	// ConnectNATS 建立 NATS 管理连接。
	ConnectNATS NATSConnector
	// SeedSteps 为种子步骤；nil 时使用 defaultSeedSteps。
	SeedSteps []seed.Step
	// HTTPClient 为健康检查使用的 HTTP 客户端；nil 时按超时创建。
	HTTPClient *http.Client
}

// NATSConnector 建立 NATS 管理连接并返回 JetStream 客户端，返回的关闭函数由调用方执行。
type NATSConnector func(ctx context.Context, cfg mq.Config) (jetstream.JetStream, func(context.Context) error, error)

// defaultConnectNATS 经 pkg/mq 建立连接；连接期间的告警（断线、异步错误）写 errOut，与命令的错误输出一致。
func defaultConnectNATS(errOut io.Writer) NATSConnector {
	return func(ctx context.Context, cfg mq.Config) (jetstream.JetStream, func(context.Context) error, error) {
		logger := slog.New(slog.NewTextHandler(errOut, &slog.HandlerOptions{Level: slog.LevelWarn}))
		c, err := mq.Connect(ctx, cfg, mq.WithLogger(logger))
		if err != nil {
			return nil, nil, err
		}
		return c.JetStream(), c.Close, nil
	}
}

func (d *Deps) withDefaults() {
	if d.Out == nil {
		d.Out = os.Stdout
	}
	if d.Err == nil {
		d.Err = os.Stderr
	}
	if d.Clock == nil {
		d.Clock = clock.Real()
	}
	if d.Environ == nil {
		d.Environ = os.Environ
	}
	if d.NewKMS == nil {
		d.NewKMS = func(cfg crypto.KMSConfig) (crypto.KMS, error) { return crypto.NewKMS(cfg, nil) }
	}
	if d.NewTransit == nil {
		d.NewTransit = func(cfg crypto.TransitConfig) (kek.TransitAdmin, error) {
			return crypto.NewTransitKMS(cfg, nil)
		}
	}
	if d.OpenTDengine == nil {
		d.OpenTDengine = func(ctx context.Context, cfg tdx.Config) (tdinit.Admin, func() error, error) {
			c, err := tdx.Open(ctx, cfg, tdx.Deps{})
			if err != nil {
				return nil, nil, err
			}
			return c, c.Close, nil
		}
	}
	if d.ConnectNATS == nil {
		d.ConnectNATS = defaultConnectNATS(d.Err)
	}
	if d.SeedSteps == nil {
		d.SeedSteps = defaultSeedSteps()
	}
}

// defaultSeedSteps 返回内置的种子步骤，当前为空：iam 的演示数据由 iam seed demo 负责（iotctl 不持有内部令牌私钥），
// 新增步骤见 docs/ops/iotctl.md。
func defaultSeedSteps() []seed.Step { return []seed.Step{} }

// Execute 执行命令行并返回进程退出码。
func Execute(ctx context.Context, args []string, deps Deps) int {
	deps.withDefaults()
	root := NewRoot(&deps) //nolint:contextcheck // 子命令通过 cmd.Context() 获取 ExecuteContext 传入的 ctx
	root.SetArgs(args)
	if err := root.ExecuteContext(ctx); err != nil {
		_, _ = fmt.Fprintf(deps.Err, "%s: %v\n", Name, err)
		return 1
	}
	return 0
}

// app 是命令共享的状态。
type app struct {
	deps       *Deps
	configFile string
}

// NewRoot 构造根命令（deps 须已填充默认值）。
func NewRoot(deps *Deps) *cobra.Command {
	a := &app{deps: deps, configFile: config.DefaultFile}
	root := &cobra.Command{
		Use:           Name,
		Short:         "IoT 平台运维命令行：密钥与 CA、基础设施初始化、种子数据、健康检查、迁移与 outbox 恢复",
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	root.SetOut(deps.Out)
	root.SetErr(deps.Err)
	root.PersistentFlags().StringVarP(&a.configFile, "config", "c", config.DefaultFile,
		"配置文件路径（也可用环境变量 "+config.EnvPrefix+"CONFIG 指定；默认文件不存在时只使用默认值与环境变量）")
	root.AddCommand(
		a.versionCommand(), a.kekCommand(), a.jwtCommand(), a.caCommand(), a.tdengineCommand(),
		a.pgCommand(), a.natsCommand(), a.outboxCommand(), a.seedCommand(), a.healthCommand(), a.migrateCommand(),
	)
	return root
}

// loadConfig 加载配置：--config 显式指定或 IOT_IOTCTL_CONFIG 非空时文件必须存在。
func (a *app) loadConfig(cmd *cobra.Command) (config.Config, error) {
	return a.loadConfigFrom(cmd, a.deps.Environ())
}

// loadConfigFrom 用同一份环境快照检查凭据来源并加载配置。
func (a *app) loadConfigFrom(cmd *cobra.Command, env []string) (config.Config, error) {
	path, explicit := a.configFile, cmd.Flags().Changed("config")
	if !explicit {
		if v := lookupEnv(env, config.EnvPrefix+"CONFIG"); v != "" {
			path, explicit = v, true
		}
	}
	return config.Load(path, explicit, func() []string { return env })
}

func lookupEnv(environ []string, key string) string {
	prefix := key + "="
	for _, kv := range environ {
		if len(kv) > len(prefix) && kv[:len(prefix)] == prefix {
			return kv[len(prefix):]
		}
	}
	return ""
}

func (a *app) versionCommand() *cobra.Command {
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "version",
		Short: "输出版本信息",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			info := buildinfo.Get()
			if asJSON {
				return writeJSON(cmd.OutOrStdout(), info)
			}
			_, err := fmt.Fprintf(cmd.OutOrStdout(), "%s %s (commit %s, built %s, %s)\n",
				Name, info.Version, info.Commit, info.BuildTime, info.GoVersion)
			return err
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, "以 JSON 输出")
	return cmd
}

// writeJSON 以缩进 JSON 输出 v。
func writeJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

// printf 向 w 输出格式化文本；输出失败（如管道关闭）时返回错误。
func printf(w io.Writer, format string, args ...any) error {
	_, err := fmt.Fprintf(w, format, args...)
	return err
}
