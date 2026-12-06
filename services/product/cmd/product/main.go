// Command product 是产品与物模型服务（设计文档 docs/design/product.md）：品类与标准模板、产品与配置、物模型
// （草稿、版本、发布台账、兼容性与行长预算检查、导入导出）、自定义 Topic 类，以及下游服务读取已发布配置的内部接口。
//
// 子命令：serve（运行服务）、migrate（数据库迁移）、version、probe（容器健康检查）。product 没有运维子命令。
package main

import (
	"os"
	_ "time/tzdata" // GO-83：distroless 镜像内没有时区数据库

	"github.com/linxin2429/Starling/pkg/app/cli"
	"github.com/linxin2429/Starling/services/product/conf"
	"github.com/linxin2429/Starling/services/product/server"
)

func main() {
	os.Exit(cli.Execute(cli.Spec{
		Name:      conf.Name,
		Short:     "产品与物模型服务（品类、产品、物模型、Topic 类、内部接口）",
		EnvPrefix: conf.EnvPrefix,
		Serve:     server.Serve,
		Migrate:   server.Migrate,
	}))
}
