// Command device 是设备服务（设计文档 docs/design/device.md）：设备注册与凭证、启停与删除、标签与数据范围、检索 DSL、
// 静态与动态分组、异步导入导出、连接状态落库，以及认证上下文、设备集合与设备身份等内部接口。
//
// 子命令：serve（运行服务）、migrate（数据库迁移）、version、probe（容器健康检查）。device 在 P1 没有运维子命令。
package main

import (
	"os"
	_ "time/tzdata" // GO-83：distroless 镜像内没有时区数据库

	"github.com/linxin2429/Starling/pkg/app/cli"
	"github.com/linxin2429/Starling/services/device/conf"
	"github.com/linxin2429/Starling/services/device/server"
)

func main() {
	os.Exit(cli.Execute(cli.Spec{
		Name:      conf.Name,
		Short:     "设备服务（设备、凭证、分组、检索、导入导出、内部接口）",
		EnvPrefix: conf.EnvPrefix,
		Serve:     server.Serve,
		Migrate:   server.Migrate,
	}))
}
