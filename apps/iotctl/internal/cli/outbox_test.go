package cli_test

import (
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/idgen"
)

func TestOutboxRequeueInput(t *testing.T) {
	t.Parallel()
	h := newHarness(t)
	id := idgen.NewString()
	for _, tc := range []struct{ flags, want string }{
		{"--all --platform", "--service"},
		{"--service apigw --all --platform", "--service"},
		{"--service iam --all", "--tenant-id"},
		{"--service iam --tenant-id " + id + " --platform --all", "platform"},
		{"--service iam --tenant-id invalid --all", "UUIDv7"},
		{"--service iam --platform", "--id"},
		{"--service iam --platform --id=", "UUIDv7"},
		{"--service iam --platform --id= --all", "all"},
		{"--service iam --platform --id " + id + " --all", "all"},
		{"--service iam --platform --id " + id + " --id " + id, "重复"},
		{"--service device --platform --all --execute", "--operator"},
		{"--service device --platform --all --execute --operator=-oops", "--operator"},
		{"--service iam --tenant-id " + id + " --id " + id + " --id " + idgen.NewString(), "PASSWORD_FILE"},
	} {
		args := append([]string{"outbox", "requeue"}, strings.Fields(tc.flags)...)
		assert.Contains(t, h.mustFail(args...), tc.want, tc.flags)
	}
}

func TestOutboxRejectsRegisteredCredential(t *testing.T) {
	t.Parallel()
	password := rand.Text()
	dir := t.TempDir()
	file := filepath.Join(dir, "password")
	deny := filepath.Join(dir, "dev-secret.sha256")
	require.NoError(t, os.WriteFile(file, []byte(password+"\n"), 0o600))
	require.NoError(t, os.WriteFile(deny, fmt.Appendf(nil, "%x\n", sha256.Sum256([]byte(password))), 0o600))
	for _, env := range []string{"prod", "staging"} {
		h := newHarness(t, "IOT_IOTCTL_ENV="+env, "IOT_IOTCTL_DEV_SECRET_SHA256_FILE="+deny,
			"IOT_IOTCTL_OUTBOX__PASSWORD_FILE="+file, "IOT_IOTCTL_OUTBOX__DSN=postgres://pki_app@pg/iot_pki?sslmode=verify-full")
		got := h.mustFail("outbox", "requeue", "--service", "pki", "--tenant-id", idgen.NewString(), "--all")
		assert.Contains(t, got, "outbox: 配置加载失败")
		assert.NotContains(t, got, password)
		assert.NotContains(t, got, file)
	}
}

func TestOutboxRequeueFile(t *testing.T) {
	t.Parallel()
	pw := rand.Text()
	dir := t.TempDir()
	secret := filepath.Join(dir, "password")
	require.NoError(t, os.WriteFile(secret, []byte(pw), 0o600))
	yaml := filepath.Join(dir, "config.yaml")
	require.NoError(t, os.WriteFile(yaml, []byte("outbox:\n  password: "+pw+"\n"), 0o600))
	const prefix = "IOT_IOTCTL_OUTBOX__"
	file := prefix + "PASSWORD_FILE=" + secret
	for _, env := range [][]string{
		{"PGPASSWORD=" + pw, "IOT_IOTCTL_PG__PASSWORD_FILE=" + secret},
		{"IOT_IOTCTL_CONFIG=" + yaml},
		{prefix + "PASSWORD=" + pw},
		{prefix + "PASSWORD=" + pw, file},
		{file, "IOT_IOTCTL_OUTBOX.password=" + pw},
		{file, "IOT_IOTCTL_OUTBOX.password_FILE=" + secret},
		{file, file},
	} {
		h := newHarness(t, env...)
		got := h.mustFail("outbox", "requeue", "--service", "iam", "--platform", "--all")
		assert.Contains(t, got, "PASSWORD_FILE")
		assert.NotContains(t, got, pw)
	}
	for _, env := range [][]string{
		{prefix + "PASSWORD_FILE=" + secret + "-" + pw},
		{file, prefix + "DSN=postgres://iam_app:" + pw + "@pg/iot_iam?sslmode=disable"},
		{file, "IOT_IOTCTL_ENV=staging", prefix + "DSN=postgres://iam_app@pg/iot_iam?sslmode=disable"},
		{file, "IOT_IOTCTL_ENV=prod", prefix + "DSN=postgres://iam_app@pg/iot_iam?sslmode=disable"},
	} {
		h := newHarness(t, env...)
		got := h.mustFail("outbox", "requeue", "--service", "iam", "--platform", "--all")
		assert.NotContains(t, got, pw)
		assert.NotContains(t, got, secret)
		assert.NotContains(t, got, "数据库操作失败")
	}
}
