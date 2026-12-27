//go:build !scriptvectors

package executor

import (
	"os"

	"golang.org/x/sys/unix"

	"github.com/linxin2429/Starling/services/script/internal/data/process"
	"github.com/linxin2429/Starling/services/script/internal/data/sandbox"
)

func runTestWorker() error {
	in, err := process.PollableInput(unix.Stdin)
	if err != nil {
		return err
	}
	return sandbox.Serve(in, os.Stdout, func() { os.Exit(0) })
}
