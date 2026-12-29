package p3check

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDLQTarget(t *testing.T) {
	dir := t.TempDir()
	// 保留一个日常项目，其端口不能被另一个项目名认领。
	const docker = `#!/bin/sh
set -eu
if [ "$1" = context ]; then
    test "$2 $3" = "inspect --format"
    echo "$TRANSPORT"
    exit
fi
test "$1 $2 $3 $4 $5" = 'ps --no-trunc --filter label=com.docker.compose.service=nats --format'
printf 'daily\tstarling\t127.0.0.1:4222->4222/tcp\n'
for id in $IDS; do printf '%s\t%s\t%s\n' "$id" "$PROJECT" "$BINDINGS"; done
`
	require.NoError(t, os.WriteFile(filepath.Join(dir, "docker"), []byte(docker), 0o700))
	t.Setenv("PATH", dir)
	const local = "127.0.0.1"
	const project = "starling-check-ab1234"
	t.Setenv("TRANSPORT", "unix")
	t.Setenv("IDS", "first")
	t.Setenv("BINDINGS", "6222/tcp, 127.0.0.1:14222->4222/tcp, 127.0.0.1:4222->8222/tcp")
	for _, name := range []string{project, "starling-p3-check", "starling-p3-check-2", "starling-e2e-123-1"} {
		t.Setenv("PROJECT", name)
		id, err := DLQTarget(t.Context(), name, local, "14222")
		require.NoError(t, err)
		require.Equal(t, "first", id)
	}
	for _, name := range []string{"", "starling", "starling-check-", "starling-e2e-123-1-dev"} {
		_, err := DLQTarget(t.Context(), name, local, "14222")
		require.ErrorContains(t, err, "隔离验收项目")
	}
	t.Setenv("PROJECT", project)
	for _, transport := range []string{"tcp", "ssh", ""} {
		t.Setenv("TRANSPORT", transport)
		_, err := DLQTarget(t.Context(), project, local, "14222")
		require.ErrorContains(t, err, "本机 Docker")
	}
	t.Setenv("TRANSPORT", "unix")
	_, err := DLQTarget(t.Context(), project, "192.0.2.1", "14222")
	require.ErrorContains(t, err, "隔离验收项目")
	_, err = DLQTarget(t.Context(), project, local, "4222")
	require.ErrorContains(t, err, "不属于")
	t.Setenv("IDS", "")
	_, err = DLQTarget(t.Context(), project, local, "14222")
	require.ErrorContains(t, err, "不属于")
	t.Setenv("IDS", "first second")
	_, err = DLQTarget(t.Context(), project, local, "14222")
	require.ErrorContains(t, err, "多个")
	t.Setenv("IDS", "replacement")
	t.Setenv("BINDINGS", "0.0.0.0:14222->4222/tcp, [::]:14222->4222/tcp")
	id, err := DLQTarget(t.Context(), project, local, "14222")
	require.NoError(t, err)
	require.Equal(t, "replacement", id)
	t.Setenv("PATH", "")
	_, err = DLQTarget(t.Context(), project, local, "14222")
	require.ErrorContains(t, err, "查询 Docker")
}
