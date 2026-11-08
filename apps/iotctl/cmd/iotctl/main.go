// Command iotctl 是 IoT 平台的运维命令行：KEK / JWT 签名密钥 / 平台 CA 的初始化与轮换、
// TDengine 库初始化、种子数据、健康检查与数据库迁移透传。用法见 docs/ops/iotctl.md。
package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"
	_ "time/tzdata" // GO-83：distroless 镜像内没有时区数据库

	"github.com/dengxinlin/iot-platform/apps/iotctl/internal/cli"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := cli.Execute(ctx, os.Args[1:], cli.Deps{})
	stop()
	os.Exit(code)
}
