//go:build !scriptvectors

package executor

import (
	"os"

	"github.com/linxin2429/Starling/services/script/internal/data/sandbox"
)

func runTestWorker() error {
	return sandbox.Serve(os.Stdin, os.Stdout, func() { os.Exit(0) })
}
