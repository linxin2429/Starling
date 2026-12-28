package conf

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestArchiveLimits(t *testing.T) {
	t.Parallel()
	cfg := defaultWorkflow()
	require.NoError(t, cfg.validate())
	require.Equal(t, 4, cfg.ArchiveRPCPerSecond)
	require.Equal(t, int64(20<<30), cfg.ArchiveReservedBytes)
	for name, change := range map[string]func(*Workflow){
		"no slots":       func(w *Workflow) { w.ArchiveRPCPerSecond = 0 },
		"too many slots": func(w *Workflow) { w.ArchiveRPCPerSecond = 41 },
		"no budget":      func(w *Workflow) { w.ArchiveReservedBytes = 0 },
		"inexact":        func(w *Workflow) { w.ArchiveReservedBytes = 1 << 53 },
		"policy":         func(w *Workflow) { w.ArchiveReplayPolicy = -1 },
		"empty batch":    func(w *Workflow) { w.ArchiveBatch = 0 },
		"large batch":    func(w *Workflow) { w.ArchiveBatch = 101 },
	} {
		t.Run(name, func(t *testing.T) {
			c := cfg
			change(&c)
			require.Error(t, c.validate())
		})
	}
}
