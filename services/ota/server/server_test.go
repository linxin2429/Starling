package server

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestInvalidStartup(t *testing.T) {
	bad := filepath.Join(t.TempDir(), "absent")
	t.Setenv("IOT_OTA_APP__DEV_SECRET_SHA256_FILE", bad)
	require.Error(t, Serve(t.Context(), ""))
	require.Error(t, Migrate(t.Context(), "", []string{"up"}))
}
