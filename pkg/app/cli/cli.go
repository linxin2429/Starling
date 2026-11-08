// Package cli 为服务与应用提供统一的命令行入口：serve / migrate / version / probe。
//
// probe 为内置子命令，请求管理端口的就绪端点，供 distroless 镜像的容器 healthcheck 使用
// （如 compose 中的 ["CMD", "/usr/local/bin/app", "probe"]）。
//
// 每个服务的 main 函数只需：
//
//	func main() {
//		os.Exit(cli.Execute(cli.Spec{
//			Name:      "device",
//			EnvPrefix: "IOT_DEVICE_",
//			Serve:     server.Serve,
//			Migrate:   server.Migrate,
//		}))
//	}
package cli

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	"github.com/spf13/cobra"

	"github.com/dengxinlin/iot-platform/pkg/buildinfo"
)

// Spec 描述一个可执行程序。
type Spec struct {
	// Name 为程序名（与服务名一致）。
	Name string
	// Short 为一句话说明。
	Short string
	// EnvPrefix 为环境变量前缀（如 IOT_DEVICE_），配置文件路径也可由 <前缀>CONFIG 指定。
	EnvPrefix string
	// DefaultConfig 为默认配置文件路径；为空时使用 /etc/iot/<Name>.yaml。
	DefaultConfig string
	// Serve 启动服务并阻塞直到退出。
	Serve func(ctx context.Context, configFile string) error
	// Migrate 执行数据库迁移（可选），args 为 up / down / status / version 等子命令参数。
	Migrate func(ctx context.Context, configFile string, args []string) error
	// ProbeURL 为内置 probe 子命令的默认探测地址（可选）；为空时使用 DefaultProbeURL，
	// 管理端口不是默认 :9090 的程序应设置，或在调用时以 --url 指定。
	ProbeURL string
	// Commands 为额外的子命令。
	Commands []*cobra.Command
	// Out 为命令输出（默认 os.Stdout，测试可替换）。
	Out io.Writer
}

// Execute 解析命令行并执行，返回进程退出码。
func Execute(spec Spec) int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return ExecuteArgs(ctx, spec, os.Args[1:])
}

// ExecuteArgs 使用给定参数执行（便于测试）。
func ExecuteArgs(ctx context.Context, spec Spec, args []string) int {
	root := NewRootCommand(spec) //nolint:contextcheck // 子命令通过 cmd.Context() 获取 ExecuteContext 传入的 ctx
	root.SetArgs(args)
	if err := root.ExecuteContext(ctx); err != nil {
		fmt.Fprintf(root.ErrOrStderr(), "%s: %v\n", spec.Name, err)
		return 1
	}
	return 0
}

// NewRootCommand 构造根命令。
func NewRootCommand(spec Spec) *cobra.Command {
	if spec.Out == nil {
		spec.Out = os.Stdout
	}
	configFile := spec.DefaultConfig
	if configFile == "" {
		configFile = "/etc/iot/" + spec.Name + ".yaml"
	}
	if v := os.Getenv(spec.EnvPrefix + "CONFIG"); spec.EnvPrefix != "" && v != "" {
		configFile = v
	}
	root := &cobra.Command{
		Use:           spec.Name,
		Short:         spec.Short,
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	root.SetOut(spec.Out)
	root.PersistentFlags().StringVarP(&configFile, "config", "c", configFile, "配置文件路径（文件不存在时仅使用默认值与环境变量）")

	serve := &cobra.Command{
		Use:   "serve",
		Short: "启动服务",
		RunE: func(cmd *cobra.Command, _ []string) error {
			if spec.Serve == nil {
				return errors.New("未实现 serve")
			}
			return spec.Serve(cmd.Context(), configFile)
		},
	}
	root.AddCommand(serve, versionCommand(spec), ProbeCommand(spec.ProbeURL))
	if spec.Migrate != nil {
		root.AddCommand(&cobra.Command{
			Use:   "migrate [up|down|status|version|redo|reset] [参数...]",
			Short: "执行数据库迁移",
			Args:  cobra.MinimumNArgs(1),
			RunE: func(cmd *cobra.Command, args []string) error {
				return spec.Migrate(cmd.Context(), configFile, args)
			},
		})
	}
	root.AddCommand(spec.Commands...)
	return root
}

func versionCommand(spec Spec) *cobra.Command {
	var asJSON bool
	cmd := &cobra.Command{
		Use:   "version",
		Short: "输出版本信息",
		RunE: func(cmd *cobra.Command, _ []string) error {
			info := buildinfo.Get()
			if asJSON {
				return json.NewEncoder(cmd.OutOrStdout()).Encode(info)
			}
			_, err := fmt.Fprintf(cmd.OutOrStdout(), "%s %s (commit %s, built %s, %s)\n",
				spec.Name, info.Version, info.Commit, info.BuildTime, info.GoVersion)
			return err
		},
	}
	cmd.Flags().BoolVar(&asJSON, "json", false, "以 JSON 输出")
	return cmd
}
