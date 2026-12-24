// Command simulator 生成可重复的设备负载并核对压测记录。
package main

import (
	"context"
	"os"

	"github.com/linxin2429/Starling/apps/simulator/internal/cli"
)

func main() { os.Exit(cli.Execute(context.Background(), os.Args[1:], os.Stdout, os.Stderr)) }
