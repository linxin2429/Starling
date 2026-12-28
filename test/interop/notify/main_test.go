package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCLIRequiresSuiteAndSealedPlan(t *testing.T) {
	for _, tc := range []struct {
		suites string
		args   []string
	}{
		{"other,interoperation", []string{"-dir", "opaque", "-plan-sha256", "missing"}},
		{"interop", []string{"-dir", "opaque"}},
		{"interop", []string{"-plan-sha256", "opaque"}},
		{"interop", []string{"-opaque", "do-not-echo"}},
		{"interop", []string{"-dir", "opaque", "-plan-sha256", "missing", "opaque"}},
	} {
		var stdout, stderr bytes.Buffer
		require.Equal(t, 4, run(tc.args, tc.suites, &stdout, &stderr))
		require.Empty(t, stdout.String())
		require.Equal(t, usage, stderr.String())
	}
}

type unwritable struct{}

func (unwritable) Write([]byte) (int, error) {
	return 0, errors.New("不可写")
}

func TestCLINoAuthorization(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.Chmod(dir, 0o700))
	plan := fmt.Sprintf(`{"version":1,"run":1,"commit":%q,"config_sha256":%q,"sealed_ms":1,"channels":[]}`,
		strings.Repeat("a", 40), strings.Repeat("b", 64))
	hash := sha256.Sum256([]byte(plan))
	pin := hex.EncodeToString(hash[:])
	ledger := fmt.Sprintf(`{"version":1,"run":1,"plan_sha256":%q,"channels":[],"attempts":[]}`, pin)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "n1-plan.json"), []byte(plan), 0o400))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "n1-ledger.json"), []byte(ledger), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "n1-terminal.jsonl"), nil, 0o600))
	args := []string{"-dir", dir, "-plan-sha256", pin}
	var stdout, stderr bytes.Buffer
	require.Equal(t, 2, run(args, "e2e,interop", &stdout, &stderr))
	require.Empty(t, stderr.String())
	require.Contains(t, stdout.String(), `"result":"unverified"`)
	require.Contains(t, stdout.String(), `"expected":27`)
	require.Contains(t, stdout.String(), `"no_approval"`)
	require.NotContains(t, stdout.String(), dir)
	stdout.Reset()
	require.Equal(t, 2, run(append([]string{"-receipts"}, args...), "interop", &stdout, &stderr))
	require.Empty(t, stdout.String())
	require.Equal(t, 4, run(args, "interop", unwritable{}, &stderr))
	require.Contains(t, stderr.String(), "无法写入")
}
