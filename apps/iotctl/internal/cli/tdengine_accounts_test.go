package cli_test

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/iotctl/internal/cli"
	"github.com/linxin2429/Starling/apps/iotctl/internal/tdinit"
	"github.com/linxin2429/Starling/pkg/tdx"
)

const (
	rootFile   = "IOT_IOTCTL_TDENGINE__PASSWORD_FILE="
	writerFile = "IOT_IOTCTL_TD_ACCOUNTS__WRITER_PASSWORD_FILE="
	readerFile = "IOT_IOTCTL_TD_ACCOUNTS__READER_PASSWORD_FILE="
)

func tdPassword() string { return "Aa3#" + rand.Text() }

func tdFile(t *testing.T, password string) string {
	t.Helper()
	name := filepath.Join(t.TempDir(), "credential")
	require.NoError(t, os.WriteFile(name, []byte(password+"\n"), 0o600))
	return name
}

func tdAccountEnv(t *testing.T, endpoint, root, writer, reader string) []string {
	t.Helper()
	return []string{
		"IOT_IOTCTL_TDENGINE__ENDPOINTS=" + endpoint,
		"IOT_IOTCTL_TDENGINE__USER=root",
		rootFile + tdFile(t, root),
		writerFile + tdFile(t, writer),
		readerFile + tdFile(t, reader),
	}
}

func forbidTDConnect(t *testing.T, h *harness) {
	t.Helper()
	h.deps.OpenTDengine = func(context.Context, tdx.Config) (tdinit.Admin, func() error, error) {
		t.Fatal("不应连接 TDengine")
		return nil, nil, nil
	}
}

func TestTDAccountInput(t *testing.T) {
	t.Parallel()
	root, writer, reader := tdPassword(), tdPassword(), tdPassword()
	env := tdAccountEnv(t, "td:6041", root, writer, reader)
	h := newHarness(t)
	forbidTDConnect(t, h)
	assert.Contains(t, h.mustRun("tdengine", "accounts", "--dry-run"), "SYSINFO 0")
	h.mustFail("tdengine", "accounts", "--dry-run", "--check")
	h.mustFail("tdengine", "accounts", "--db", "iot_ops")
	h.mustFail("tdengine", "accounts", "root")

	staging, prod := "IOT_IOTCTL_ENV=staging", "IOT_IOTCTL_ENV=prod"
	fp := "IOT_IOTCTL_DEV_SECRET_SHA256_FILE=" + tdFile(t, fmt.Sprintf("%x", sha256.Sum256([]byte(writer))))
	for _, tt := range []struct {
		name  string
		extra []string
		want  string
	}{
		{"缺少文件", nil, "READER_PASSWORD_FILE"},
		{"空文件", []string{readerFile + tdFile(t, "")}, "业务口令长度"},
		{"文件路径为空", []string{readerFile}, "secret 文件"},
		{"明文", []string{"IOT_IOTCTL_TD_ACCOUNTS__READER_PASSWORD=" + reader}, "只允许通过"},
		{"明文覆盖", []string{env[4], "IOT_IOTCTL_TDENGINE__PASSWORD=" + root}, "只允许通过"},
		{"点分别名", []string{env[4], "IOT_IOTCTL_td_accounts.writer_password=" + writer}, "只允许通过"},
		{"重复文件", []string{env[4], env[4]}, "唯一"},
		{"别名文件", []string{strings.Replace(env[4], "__", ".", 1)}, "规范"},
		{"复用管理口令", []string{readerFile + tdFile(t, root)}, "独立口令"},
		{"复用业务口令", []string{readerFile + tdFile(t, writer)}, "独立口令"},
		{"非法字符", []string{readerFile + tdFile(t, reader+"'")}, "不支持的字符"},
		{"端点内嵌口令", []string{env[4], "IOT_IOTCTL_TDENGINE__ENDPOINTS=" + root + "@td:6041"}, "host:port"},
		{"端口非法", []string{env[4], "IOT_IOTCTL_TDENGINE__ENDPOINTS=td:0"}, "管理连接配置无效"},
		{"非管理员", []string{env[4], "IOT_IOTCTL_TDENGINE__USER=other"}, "root 管理连接"},
		{"预发布明文传输", []string{env[4], staging}, "mesh_mtls"},
		{"生产明文传输", []string{env[4], prod}, "mesh_mtls"},
		{"预发布禁用指纹", []string{env[4], fp, staging}, "td_accounts.writer_password"},
		{"生产禁用指纹", []string{env[4], fp, prod}, "td_accounts.writer_password"},
		{"预发布默认口令", []string{readerFile + tdFile(t, "taosdata"), staging}, "td_accounts.reader_password"},
		{"生产开发口令", []string{readerFile + tdFile(t, "dev-"+reader), prod}, "td_accounts.reader_password"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			h := newHarness(t, slices.Concat(env[:4], tt.extra)...)
			forbidTDConnect(t, h)
			code, out, errOut := h.run("tdengine", "accounts")
			assert.Equal(t, 1, code)
			assert.Contains(t, errOut, tt.want)
			for _, secret := range []string{root, writer, reader} {
				assert.NotContains(t, out+errOut, secret)
			}
		})
	}
}

type fakeAccounts struct {
	present map[string]bool
	created []string
}

func (f *fakeAccounts) HasBusinessAccount(_ context.Context, name string) (bool, error) {
	return f.present[name], nil
}

func (f *fakeAccounts) CreateBusinessAccount(_ context.Context, name, _ string) (bool, error) {
	f.present[name] = true
	f.created = append(f.created, name)
	return true, nil
}

func TestTDAccounts(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		env, mode string
	}{
		{"dev", ""}, {"test", ""}, {"staging", "TDENGINE__TLS=true"}, {"prod", "TD_ACCOUNTS__MESH_MTLS=true"},
	} {
		t.Run(tt.env, func(t *testing.T) {
			t.Parallel()
			root, writer, reader := tdPassword(), tdPassword(), tdPassword()
			env := append(tdAccountEnv(t, "td:6041", root, writer, reader), "IOT_IOTCTL_ENV="+tt.env)
			if tt.mode != "" {
				env = append(env, "IOT_IOTCTL_"+tt.mode)
			}
			h := newHarness(t, env...)
			store := &fakeAccounts{present: map[string]bool{}}
			passwords := map[string]string{"root": root, tdx.WriterAccount: writer, tdx.ReaderAccount: reader}
			var failLogin, failClose string
			var opened, closed int
			h.deps.OpenTDengine = func(_ context.Context, conn tdx.Config) (tdinit.Admin, func() error, error) {
				assert.True(t, passwords[conn.User] == conn.Password)
				assert.Equal(t, []string{"td:6041"}, conn.Endpoints)
				assert.Equal(t, tt.env == "staging", conn.TLS)
				if conn.User == failLogin {
					return nil, nil, errors.New(conn.Password)
				}
				opened++
				return &fakeAdmin{AccountAdmin: store}, func() error {
					closed++
					if conn.User == failClose {
						return errors.New(conn.Password)
					}
					return nil
				}, nil
			}
			assert.Contains(t, h.mustFail("tdengine", "accounts", "--check"), "不存在")
			assert.Empty(t, store.created)
			store.present[tdx.ReaderAccount] = true
			for _, user := range []string{"root", tdx.ReaderAccount} {
				failLogin = user
				assert.NotContains(t, h.mustFail("tdengine", "accounts"), passwords[user])
				assert.Empty(t, store.created, "既有账号未通过核查时，缺失账号也不能创建")
			}
			failLogin = ""
			out := h.mustRun("tdengine", "accounts")
			assert.Contains(t, out, "iot_writer 已创建并核验")
			assert.Contains(t, out, "iot_reader 已核验")
			for _, secret := range passwords {
				assert.NotContains(t, out, secret)
			}
			h.mustRun("tdengine", "accounts")
			h.mustRun("tdengine", "accounts", "--check")
			assert.Equal(t, []string{tdx.WriterAccount}, store.created)
			failClose = "root"
			assert.NotContains(t, h.mustFail("tdengine", "accounts"), root)
			failClose = ""
			r, w := io.Pipe()
			require.NoError(t, r.Close())
			h.deps.Out, h.deps.Err = w, io.Discard
			h.deps.Environ = func() []string { return env }
			assert.Equal(t, 1, cli.Execute(t.Context(), []string{"tdengine", "accounts", "--check"}, h.deps))
			require.NoError(t, w.Close())
			assert.Equal(t, opened, closed)
		})
	}
}
