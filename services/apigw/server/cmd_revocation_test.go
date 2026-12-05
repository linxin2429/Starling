package server

import (
	"io"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCommandsUnimplemented(t *testing.T) {
	t.Parallel()
	cmds := Commands()
	require.Len(t, cmds, 1)
	assert.Equal(t, "revocation", cmds[0].Name())
	cmds[0].SetArgs([]string{"reset-epoch"})
	cmds[0].SetOut(io.Discard)
	cmds[0].SetErr(io.Discard)
	assert.ErrorIs(t, cmds[0].Execute(), errResetEpochUnimplemented)
}
