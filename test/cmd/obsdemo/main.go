// Command obsdemo 是 P0 验收用的可观测性示例服务（test/obsdemo，改动记录 0019）：
// 回显 iot.testing.v1.EchoService，用于验证指标 exemplar、追踪与日志在 Grafana 中的关联跳转（make verify-obs）。
package main

import (
	"os"
	_ "time/tzdata" // GO-83：distroless 镜像内没有时区数据库

	"github.com/spf13/cobra"

	"github.com/dengxinlin/iot-platform/pkg/app/cli"
	"github.com/dengxinlin/iot-platform/test/obsdemo"
)

func main() {
	os.Exit(cli.Execute(cli.Spec{
		Name:      obsdemo.Name,
		Short:     "可观测性示例服务（EchoService，gRPC + REST）",
		EnvPrefix: obsdemo.EnvPrefix,
		Serve:     obsdemo.Serve,
		Commands:  []*cobra.Command{obsdemo.ProbeCommand()},
	}))
}
