package main

import (
	"context"
	"errors"
	"os"
	"os/signal"
	"syscall"

	"github.com/linxin2429/Starling/pkg/clock"
)

func execute(ctx context.Context, args []string) error {
	if os.Getenv("IOT_TEST_SUITE") != "load" || len(args) != 1 {
		return errors.New("请通过 SIM-6 environment.sh exec 启动指令专项")
	}
	switch args[0] {
	case "client":
		return worker(ctx, clock.Real(), os.Stdin, os.Stdout)
	case "quick", "full":
		return run(ctx, clock.Real(), args[0] == "quick")
	default:
		return errors.New("指令专项只支持 quick 或 full")
	}
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := execute(ctx, os.Args[1:])
	stop()
	if err != nil {
		_, _ = os.Stderr.WriteString("指令专项失败：" + err.Error() + "\n")
		os.Exit(1)
	}
}
