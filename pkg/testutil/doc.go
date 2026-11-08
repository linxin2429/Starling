// Package testutil 提供 pkg 模块测试共用的辅助代码（TEST-06）：容器镜像版本与依赖容器的启动封装。
//
// 测试镜像版本集中定义在 images.go，与本地全栈及生产保持一致，禁止使用 latest（TEST-25）。
// 容器相关的辅助函数只在集成测试（-tags integration）中编译（TDengine 容器同时用于技术验证 -tags spike）；
// covercheck 不统计本目录。
package testutil
