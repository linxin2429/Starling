package server

import (
	"crypto/sha256"
	"encoding/hex"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/app"
	pkgconf "github.com/linxin2429/Starling/pkg/conf"
)

// writeSecret 在测试临时目录写入 secret 文件，返回路径。
func writeSecret(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "secret")
	require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
	return path
}

func TestReadSecretFile(t *testing.T) {
	t.Parallel()
	exact := strings.Repeat("a", maxSecretFileSize)
	cases := []struct {
		name, content, want, errPart string
	}{
		{name: "去掉末尾 \\n", content: "Secret-1\n", want: "Secret-1"},
		{name: "去掉末尾 \\r\\n", content: "Secret-1\r\n", want: "Secret-1"},
		{name: "只去一个换行", content: "Secret-1\n\n", want: "Secret-1\n"},
		{name: "单独的 \\r 保留", content: "Secret-1\r", want: "Secret-1\r"},
		{name: "无换行", content: "Secret-1", want: "Secret-1"},
		{name: "恰好 4 KiB", content: exact, want: exact},
		{name: "超过 4 KiB 报错不截断", content: exact + "b", errPart: "超过 4 KiB"},
		{name: "空文件", content: "", errPart: "为空"},
		{name: "只有换行", content: "\r\n", errPart: "为空"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			got, err := readSecretFile(writeSecret(t, c.content))
			if c.errPart != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), c.errPart)
				assert.Empty(t, got)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, c.want, got)
		})
	}
	_, err := readSecretFile(filepath.Join(t.TempDir(), "missing"))
	require.ErrorIs(t, err, os.ErrNotExist)
}

func TestBootstrapInput(t *testing.T) {
	t.Parallel()
	pwFile := writeSecret(t, "Corr3ct-Horse-Battery\n")
	flags := func(mutate func(f *bootstrapFlags)) bootstrapFlags {
		f := bootstrapFlags{passwordFile: pwFile, username: "root", displayName: "超管", cidrs: " 192.0.2.0/24, 198.51.100.7 "}
		mutate(&f)
		return f
	}
	cases := []struct {
		name    string
		env     string
		f       bootstrapFlags
		errPart string
		check   func(t *testing.T, in bootstrapCheck)
	}{
		{name: "未给口令文件", f: flags(func(f *bootstrapFlags) { f.passwordFile = "" }), errPart: "--admin-password-file"},
		{
			name: "口令文件不存在", f: flags(func(f *bootstrapFlags) { f.passwordFile = pwFile + ".missing" }),
			errPart: "读取 secret 文件",
		},
		{
			name: "生产缺白名单", env: app.EnvProd, f: flags(func(f *bootstrapFlags) { f.cidrs = " , " }),
			errPart: "--platform-login-cidrs",
		},
		{
			name: "白名单格式非法", f: flags(func(f *bootstrapFlags) { f.cidrs = "192.0.2.0/24,not-an-ip" }),
			errPart: "--platform-login-cidrs",
		},
		{
			name: "非生产缺白名单", f: flags(func(f *bootstrapFlags) { f.cidrs = "" }),
			check: func(t *testing.T, in bootstrapCheck) {
				assert.Empty(t, in.allowlist)
				assert.False(t, in.guarded, "非生产不附加口令检查")
			},
		},
		{
			name: "预发布仅严格检查口令", env: app.EnvStaging, f: flags(func(f *bootstrapFlags) { f.cidrs = "" }),
			check: func(t *testing.T, in bootstrapCheck) {
				assert.Empty(t, in.allowlist)
				assert.True(t, in.guarded)
			},
		},
		{
			name: "生产", env: app.EnvProd, f: flags(func(*bootstrapFlags) {}),
			check: func(t *testing.T, in bootstrapCheck) {
				assert.Equal(t, []netip.Prefix{
					netip.MustParsePrefix("192.0.2.0/24"), netip.MustParsePrefix("198.51.100.7/32"),
				}, in.allowlist)
				assert.True(t, in.guarded, "生产附加口令检查")
				assert.Equal(t, "Corr3ct-Horse-Battery", in.password)
				assert.Equal(t, "root", in.username)
				assert.Equal(t, "超管", in.displayName)
			},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			in, err := bootstrapInput(app.Config{Env: c.env}, c.f)
			if c.errPart != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), c.errPart)
				return
			}
			require.NoError(t, err)
			c.check(t, bootstrapCheck{
				allowlist: in.LoginAllowlist, guarded: in.PasswordGuard != nil, password: in.AdminPassword,
				username: in.AdminUsername, displayName: in.AdminDisplayName,
			})
		})
	}
}

// bootstrapCheck 是 bootstrapInput 结果中需要断言的部分。
type bootstrapCheck struct {
	allowlist                       []netip.Prefix
	guarded                         bool
	password, username, displayName string
}

func TestProdPasswordGuard(t *testing.T) {
	t.Parallel()
	const good = "Corr3ct-Horse-Battery"
	sum := sha256.Sum256([]byte(good))
	cases := []struct {
		name, password, errPart string
		policy                  pkgconf.SecretPolicy
	}{
		{name: "开发前缀", password: "dev-Platform-Admin-42", errPart: "开发"},
		{name: "已知弱口令", password: "admin123", errPart: "弱口令"},
		{name: "长度不足 12", password: "Xk9#mPq2", errPart: "长度不足"},
		{name: "字符种类过少", password: "abababababab", errPart: "字符种类过少"},
		{
			name: "命中禁用指纹", password: good, errPart: "指纹",
			policy: pkgconf.SecretPolicy{DenySHA256: []string{hex.EncodeToString(sum[:])}},
		},
		{name: "合格口令", password: good},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			err := prodPasswordGuard(c.policy)(c.password)
			if c.errPart == "" {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), c.errPart)
			assert.Contains(t, err.Error(), "admin_password", "错误指明字段")
			assert.NotContains(t, err.Error(), c.password, "错误不含口令原文")
		})
	}
}
