package migrate_test

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/apps/iotctl/internal/migrate"
)

// fakeService 写一个模拟服务二进制：输出收到的参数，参数含 fail 时以非 0 退出。
func fakeService(t *testing.T, dir, name string) {
	t.Helper()
	script := "#!/bin/sh\necho \"$(basename \"$0\") $*\"\ncase \"$*\" in *fail*) echo boom >&2; exit 3;; esac\n"
	require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(script), 0o700))
}

func TestRun(t *testing.T) {
	t.Parallel()
	bin := t.TempDir()
	fakeService(t, bin, "device")
	fakeService(t, bin, "iam")
	var out, errOut bytes.Buffer
	r := migrate.NewRunner(migrate.Config{BinDir: bin, ConfigDir: "/etc/iot", Services: []string{"iam", "device"}},
		&out, &errOut)

	path, argv, err := r.Command("device", []string{"up-to", "5"})
	require.NoError(t, err)
	assert.Equal(t, filepath.Join(bin, "device"), path)
	assert.Equal(t, []string{"migrate", "up-to", "5", "-c", "/etc/iot/device.yaml"}, argv)

	require.NoError(t, r.Run(t.Context(), "device", []string{"status"}))
	assert.Equal(t, "device migrate status -c /etc/iot/device.yaml\n", out.String())

	out.Reset()
	require.NoError(t, r.RunAll(t.Context(), []string{"up"}))
	assert.Equal(t, ">> migrate iam\niam migrate up -c /etc/iot/iam.yaml\n>> migrate device\n"+
		"device migrate up -c /etc/iot/device.yaml\n", out.String())

	err = r.Run(t.Context(), "device", []string{"fail"})
	require.Error(t, err)
	assert.Contains(t, errOut.String(), "boom", "stderr 透传")
	require.Error(t, r.RunAll(t.Context(), []string{"fail"}))
}

func TestCommandErrors(t *testing.T) {
	t.Parallel()
	bin := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(bin, "noexec"), []byte("x"), 0o600))
	require.NoError(t, os.Mkdir(filepath.Join(bin, "dir"), 0o700))
	r := migrate.NewRunner(migrate.Config{BinDir: bin}, &bytes.Buffer{}, &bytes.Buffer{})
	tests := []struct {
		name    string
		service string
		args    []string
	}{
		{"服务名含路径", "../evil", []string{"up"}},
		{"服务名含大写", "Device", []string{"up"}},
		{"缺少参数", "device", nil},
		{"二进制不存在", "missing", []string{"up"}},
		{"不可执行", "noexec", []string{"up"}},
		{"是目录", "dir", []string{"up"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, _, err := r.Command(tt.service, tt.args)
			require.Error(t, err)
			require.Error(t, r.Run(t.Context(), tt.service, tt.args))
		})
	}
	require.Error(t, r.RunAll(t.Context(), []string{"up"}), "未配置 services")

	pathRunner := migrate.NewRunner(migrate.Config{}, &bytes.Buffer{}, &bytes.Buffer{})
	_, _, err := pathRunner.Command("iotctl-no-such-service", []string{"up"})
	require.Error(t, err, "PATH 中不存在")
	bin2, _, err := pathRunner.Command("sh", []string{"up"})
	require.NoError(t, err, "在 PATH 中查找")
	assert.True(t, filepath.IsAbs(bin2))
}
