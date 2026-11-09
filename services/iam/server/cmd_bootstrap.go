package server

import (
	"errors"

	"github.com/spf13/cobra"
)

// errNotImplemented 表示子命令尚未实现（T1 桩，由 T3 替换为真实实现）。
var errNotImplemented = errors.New("iam: 该子命令尚未实现")

func notImplemented(*cobra.Command, []string) error { return errNotImplemented }

// bootstrapCommands 返回 bootstrap、seed、user 子命令（T1 桩：在 main 注册，T3 替换实现）。
func bootstrapCommands() []*cobra.Command {
	stub := func(use, short string) *cobra.Command {
		return &cobra.Command{Use: use, Short: short, RunE: notImplemented}
	}
	return []*cobra.Command{
		stub("bootstrap", "创建平台租户与超级管理员（已存在时不修改任何数据）"),
		stub("seed", "写入本地 / e2e 演示数据（生产拒绝执行）"),
		stub("user", "用户运维（break-glass 解锁）"),
	}
}
