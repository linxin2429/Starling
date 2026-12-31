// Command iam 是身份与访问管理服务（设计文档 docs/design/iam.md）：租户、用户、部门、角色与数据权限、认证与会话、
// 开放平台应用与 AK/SK、业务审计落库，以及 apigw 与各服务所需的内部接口。
//
// 子命令：serve（运行服务）、migrate（数据库迁移，含分区维护）、version、probe（容器健康检查），以及运维子命令
// bootstrap（平台租户与超级管理员）、seed demo（演示数据）、user unlock（break-glass 解锁）、
// dek rewrap（KEK 轮换后重新包装 DEK）、quota preserve（保留存量租户限额）。
package main

import (
	"os"
	_ "time/tzdata" // GO-83：distroless 镜像内没有时区数据库

	"github.com/linxin2429/Starling/pkg/app/cli"
	"github.com/linxin2429/Starling/services/iam/conf"
	"github.com/linxin2429/Starling/services/iam/server"
)

func main() {
	os.Exit(cli.Execute(cli.Spec{
		Name:      conf.Name,
		Short:     "身份与访问管理服务（租户、用户、角色、认证、AK/SK、审计）",
		EnvPrefix: conf.EnvPrefix,
		Serve:     server.Serve,
		Migrate:   server.Migrate,
		Commands:  server.Commands(),
	}))
}
