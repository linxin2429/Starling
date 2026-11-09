package server

import "github.com/spf13/cobra"

// dekCommands 返回 dek 子命令（T1 桩：在 main 注册，T6 替换实现）。
func dekCommands() []*cobra.Command {
	return []*cobra.Command{{
		Use: "dek", Short: "数据密钥维护（KEK 轮换后重新包装 DEK）",
		RunE: notImplemented,
	}}
}

// Commands 返回 iam 的运维子命令（bootstrap、seed、user、dek）；配置文件路径取自根命令的 --config。
func Commands() []*cobra.Command {
	return append(bootstrapCommands(), dekCommands()...)
}
