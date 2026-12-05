package server

import (
	"errors"

	"github.com/spf13/cobra"
)

// errResetEpochUnimplemented 表示 revocation reset-epoch 尚未实现（T2 实现）。
var errResetEpochUnimplemented = errors.New("apigw: revocation reset-epoch 尚未实现")

// Commands 返回 apigw 的运维子命令：revocation reset-epoch（覆盖吊销表纪元，ADR-0031 约定 4）。
// T1 只提供已在 main 注册的入口，执行时返回「未实现」错误，由 T2 替换。
func Commands() []*cobra.Command {
	reset := &cobra.Command{
		Use:   "reset-epoch",
		Short: "覆盖吊销表纪元（全部用户令牌在恢复窗口内须刷新，AK 签名拒绝纪元之前的时间戳）",
		Args:  cobra.NoArgs,
		RunE:  func(*cobra.Command, []string) error { return errResetEpochUnimplemented },
	}
	revocation := &cobra.Command{Use: "revocation", Short: "会话吊销表运维", Args: cobra.NoArgs}
	revocation.AddCommand(reset)
	return []*cobra.Command{revocation}
}
