//go:build helm

package helm_test

import (
	"fmt"
	"maps"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/idgen"
	iam "github.com/linxin2429/Starling/services/iam/conf"
)

// TestIAMKeyRotation 沿用同一组随机材料，验证预发布、切换和分别退出重叠窗口时的渲染与配置装载。
func TestIAMKeyRotation(t *testing.T) {
	t.Parallel()
	for _, env := range []string{app.EnvStaging, app.EnvProd} {
		t.Run(env, func(t *testing.T) {
			t.Parallel()
			base := render(t, env)
			oldJWT, oldRefresh := base.KeyIDs["jwt"], base.KeyIDs["refresh"]
			const newJWT, newRefresh = "iam2", "refresh2"
			keys := signingKeys(t, base.KeyIDs)
			maps.Copy(keys, signingKeys(t, map[string]string{"jwt": newJWT, "refresh": newRefresh}))
			maps.Copy(keys, signingKeys(t, map[string]string{"jwt": "iam3", "refresh": "refresh3"}))

			// 外置 iam.yaml 决定签发用的 kid。发布新材料时保持原 active，切换后仍须能验旧令牌。
			for i, phase := range []struct {
				name         string
				jwt, refresh []string // 首项为 active，余下各项仅挂载。
			}{
				{"默认单密钥", []string{oldJWT}, []string{oldRefresh}},
				{"预发布", []string{oldJWT, newJWT}, []string{oldRefresh, newRefresh}},
				{"切换签发", []string{newJWT, oldJWT}, []string{newRefresh, oldRefresh}},
				{"仅保留旧刷新密钥", []string{newJWT}, []string{newRefresh, oldRefresh}},
				{"移除旧密钥", []string{newJWT}, []string{newRefresh}},
				{"多把备用密钥", []string{newJWT, oldJWT, "iam3"}, []string{newRefresh, oldRefresh, "refresh3"}},
			} {
				t.Run(phase.name, func(t *testing.T) {
					t.Parallel()
					r := base
					if i != 0 {
						r = render(t, env, rotationValues(phase.jwt, phase.refresh)...)
						checkRotationIsolation(t, base, r)
					}
					active := maps.Clone(base.KeyIDs)
					active["jwt"], active["refresh"] = phase.jwt[0], phase.refresh[0]
					file := serviceFile(t, iam.Name, active)
					vars, files := r.project(t, r.pods[iam.Name], keys)
					require.Len(t, files, len(r.secrets["p1-iam"]))
					opt := conf.WithEnviron(func() []string { return vars })
					c, err := iam.LoadConfig(file, opt)
					require.NoError(t, err)
					require.Equal(t, env, c.App.Env)
					require.Equal(t, phase.jwt[0], c.JWT.Active)
					require.Equal(t, phase.refresh[0], c.Refresh.Active)
					require.Len(t, c.Refresh.Keys, len(phase.refresh))
					for _, id := range phase.refresh {
						want := keys[strings.ToUpper(id)+"__KEY"]
						require.True(t, want != "" && c.Refresh.Keys[id].Key == want, "refresh 密钥映射错误，kid=%s", id)
					}
					checkJWTKeys(t, c, keys, phase.jwt, oldJWT, newJWT)
					if len(phase.jwt) > 1 {
						checkFingerprints(t, iam.Name, file, vars, files)
					} else if c.JWT.Active == newJWT {
						// 旧密钥退役后，仍指向旧 active 的外置配置必须拒绝启动。
						_, err = iam.LoadConfig(serviceFile(t, iam.Name, base.KeyIDs), opt)
						require.ErrorContains(t, err, "jwt.active")
						if len(phase.refresh) == 1 {
							require.ErrorContains(t, err, "refresh.active")
						} else {
							require.NotContains(t, err.Error(), "refresh.active")
						}
					}
				})
			}
		})
	}
}

func rotationValues(jwt, refresh []string) []string {
	var flags []string
	for kind, ids := range map[string][]string{"jwt": jwt, "refresh": refresh} {
		flags = append(flags, "keyIDs."+kind+"="+ids[0])
		for i, id := range ids[1:] {
			flags = append(flags, fmt.Sprintf("additionalKeyIDs.%s[%d]=%s", kind, i, id))
		}
	}
	return flags
}

// checkJWTKeys 用渲染后装载的密钥集验签，覆盖新密钥预发布和旧密钥退役两个边界。
func checkJWTKeys(t *testing.T, c iam.Config, keys map[string]string, expected []string, oldJWT, newJWT string) {
	t.Helper()
	require.Len(t, c.JWT.Keys, len(expected))
	set := authn.KeySetConfig{Active: c.JWT.Active}
	for _, id := range expected {
		got := c.JWT.Keys[id].PrivateKey
		want := strings.TrimRight(keys[strings.ToUpper(id)+"__PRIVATE_KEY"], "\r\n")
		require.True(t, got != "" && got == want, "JWT 密钥映射错误，kid=%s", id)
		set.Keys = append(set.Keys, authn.KeyConfig{ID: id, PrivateKey: got})
	}
	ring, err := authn.NewKeySetFromConfig(set)
	require.NoError(t, err)
	require.Equal(t, expected[0], ring.SigningKeyID())
	clk := clock.NewFake(time.Unix(1800000000, 0))
	verifier, err := authn.NewUserTokenVerifier(c.UserToken, ring, clk)
	require.NoError(t, err)
	for _, id := range []string{oldJWT, newJWT} {
		// 使用同一远端属性的原始材料签发，不从待验证的挂载结果中取值。
		issuerKey, err := authn.ParseSigningKeyPEM(id, []byte(keys[strings.ToUpper(id)+"__PRIVATE_KEY"]))
		require.NoError(t, err)
		one, err := authn.NewKeySet(&issuerKey)
		require.NoError(t, err)
		issuer, err := authn.NewUserTokenIssuer(c.UserToken, one, clk, idgen.V7{})
		require.NoError(t, err)
		token, _, err := issuer.Issue(authn.UserClaims{Subject: idgen.NewString(), TenantID: idgen.NewString()})
		require.NoError(t, err)
		_, err = verifier.Verify(t.Context(), token)
		if _, present := c.JWT.Keys[id]; present {
			require.NoError(t, err, id)
		} else {
			require.ErrorIs(t, err, authn.ErrTokenInvalid, id)
		}
	}
}

// checkRotationIsolation 确认其他服务与迁移的凭据、挂载和环境变量完全不变。
func checkRotationIsolation(t *testing.T, base, rotated release) {
	t.Helper()
	require.Equal(t, base.jobs, rotated.jobs)
	require.Len(t, rotated.secrets, len(base.secrets))
	for target, props := range base.secrets {
		if target != "p1-iam" {
			require.Equal(t, props, rotated.secrets[target], target)
		}
	}
	for name, pod := range base.pods {
		if name != iam.Name {
			require.Equal(t, pod, rotated.pods[name], name)
		}
	}
}

func TestRejectInvalidRotationIDs(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ override, reason string }{
		{"jwt[0]=iam1", "kid 不得重复"},
		{"refresh[0]=refresh1", "kid 不得重复"},
		{"refresh[0]=product1", "kid 不得重复"},
		{"jwt[0]=shared,additionalKeyIDs.refresh[0]=shared", "kid 不得重复"},
		{"jwt[0]=same,additionalKeyIDs.jwt[1]=same", "additionalKeyIDs"},
		{"refresh[0]=same,additionalKeyIDs.refresh[1]=same", "additionalKeyIDs"},
		{"jwt[0]=invalid-id", "additionalKeyIDs"},
		{"refresh[0]=Upper", "additionalKeyIDs"},
		{"jwt[0]=1invalid", "additionalKeyIDs"},
		{"refresh[0]=" + strings.Repeat("r", 33), "additionalKeyIDs"},
	} {
		t.Run(tc.override, func(t *testing.T) {
			t.Parallel()
			for _, release := range []string{"p1", "access"} {
				args := []string{"template", release, chart, "--set-string", "additionalKeyIDs." + tc.override}
				if release == "access" {
					args = append(args, "--set-string", "migrationAccessFor=p1")
				}
				_, err := exec.CommandContext(t.Context(), "helm", args...).Output()
				var exit *exec.ExitError
				require.ErrorAs(t, err, &exit, release)
				require.Contains(t, string(exit.Stderr), tc.reason, release)
			}
		})
	}
}
