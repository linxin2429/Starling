package biz_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

func TestAuthGenerateCaptcha(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		client biz.ClientMeta
		setup  func(e *authEnv)
		reason string
		calls  []string
		check  func(t *testing.T, e *authEnv, v *biz.CaptchaView)
	}{
		{
			name: "可信来源按 IP 限流并保存 TTL", client: authTrusted, calls: []string{"captcha:203.0.113.7"},
			check: func(t *testing.T, e *authEnv, v *biz.CaptchaView) {
				assert.Equal(t, &biz.CaptchaView{
					ID: "cap-1", Image: []byte{0x89, 'P'}, ContentType: "image/png", ExpireAt: authNow.Add(2 * time.Minute),
				}, v)
				assert.Equal(t, "ab3cd", e.state.captchas["cap-1"])
				assert.Equal(t, 2*time.Minute, e.state.saved["cap-1"])
			},
		},
		{
			name: "不可信来源按对端地址限流", client: authUntrusted, calls: []string{"untrusted:10.0.0.9"},
			check: func(t *testing.T, _ *authEnv, v *biz.CaptchaView) { assert.Equal(t, "cap-1", v.ID) },
		},
		{
			name: "限流", client: authTrusted, calls: []string{"captcha:203.0.113.7"},
			setup:  func(e *authEnv) { e.limiter.errs["captcha:203.0.113.7"] = authRateLimited() },
			reason: errorx.ReasonRateLimited,
		},
		{
			name: "Valkey 不可用", client: authTrusted, calls: []string{"captcha:203.0.113.7"},
			setup:  func(e *authEnv) { e.state.errs["SaveCaptcha"] = biz.ErrStateUnavailable },
			reason: errorx.ReasonUnavailable,
			check: func(t *testing.T, e *authEnv, _ *biz.CaptchaView) {
				assert.Equal(t, 1, e.metrics.fallbacks["login_state"])
			},
		},
		{
			name: "保存的其他错误原样返回", client: authTrusted, calls: []string{"captcha:203.0.113.7"},
			setup:  func(e *authEnv) { e.state.errs["SaveCaptcha"] = errAuthBoom },
			reason: errorx.ReasonInternal,
		},
		{
			name: "工厂失败原样返回", client: authTrusted, calls: []string{"captcha:203.0.113.7"},
			setup:  func(e *authEnv) { e.captchas.err = errAuthBoom },
			reason: errorx.ReasonInternal,
			check: func(t *testing.T, e *authEnv, _ *biz.CaptchaView) {
				assert.Zero(t, e.state.calls["SaveCaptcha"])
			},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := newAuthEnv(t)
			if c.setup != nil {
				c.setup(e)
			}
			v, err := e.uc().GenerateCaptcha(t.Context(), c.client)
			if c.reason == "" {
				require.NoError(t, err)
			} else {
				requireAuthReason(t, err, c.reason, nil)
			}
			assert.Equal(t, c.calls, e.limiter.calls)
			if c.check != nil {
				c.check(t, e, v)
			}
		})
	}
}
