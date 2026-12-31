package cli_test

import (
	"crypto/rand"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPGInput(t *testing.T) {
	t.Parallel()
	pw := rand.Text()
	name := filepath.Join(t.TempDir(), "pw")
	require.NoError(t, os.WriteFile(name, []byte(pw), 0o600))
	for _, env := range [][]string{
		{"IOT_IOTCTL_PG__PASSWORD=" + pw},
		{"IOT_IOTCTL_PG__PASSWORD=" + pw, "IOT_IOTCTL_PG__PASSWORD_FILE=" + name},
		{"IOT_IOTCTL_PG__APP_PASSWORD=" + pw},
		{"IOT_IOTCTL_PG__PURGE_PASSWORD=" + pw},
		{"IOT_IOTCTL_PG__PASSWORD_FILE=" + name + "-absent"},
		{"IOT_IOTCTL_PG__DSN=postgres://op:" + pw + "@pg/postgres?sslmode=disable"},
	} {
		h := newHarness(t, env...)
		got := h.mustFail("pg", "init", "--service", "pki")
		assert.NotContains(t, got, pw)
	}
	h := newHarness(t)
	assert.Contains(t, h.mustFail("pg", "init"), "--service")
	assert.Contains(t, h.mustFail("pg", "init", "--service", "apigw"), "--service")
}
