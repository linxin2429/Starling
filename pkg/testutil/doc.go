// Package testutil 提供 pkg 模块测试共用的辅助代码（TEST-06）：容器镜像版本与依赖容器的启动封装。
//
// 容器相关的辅助函数只在集成测试（-tags integration）中编译；covercheck 不统计本目录。
package testutil

// ValkeyImage 是集成测试使用的 Valkey 镜像，与本地全栈和生产保持一致（TEST-25）。
const ValkeyImage = "valkey/valkey:8.1.11"
