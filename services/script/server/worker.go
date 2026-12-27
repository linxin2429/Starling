package server

import (
	"os"

	"github.com/spf13/cobra"
	"golang.org/x/sys/unix"

	"github.com/linxin2429/Starling/services/script/internal/data/process"
	"github.com/linxin2429/Starling/services/script/internal/data/sandbox"
)

// WorkerCommand 在独立的子进程执行脚本。此命令不加载服务配置、令牌或客户端。
func WorkerCommand() *cobra.Command {
	var limit uint64
	cmd := &cobra.Command{
		Use: "worker", Hidden: true, Args: cobra.NoArgs,
		RunE: func(*cobra.Command, []string) error {
			if err := process.LimitData(limit); err != nil {
				return err
			}
			in, err := process.PollableInput(unix.Stdin)
			if err != nil {
				return err
			}
			// 输入管道只有父进程持有写端。父进程退出时即使脚本阻塞在原生函数中也不能留下孤儿进程。
			return sandbox.Serve(in, os.Stdout, func() { os.Exit(0) })
		},
	}
	cmd.Flags().Uint64Var(&limit, "memory-limit-bytes", 0, "执行子进程的数据段上限")
	return cmd
}
