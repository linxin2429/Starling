package biz

import (
	"context"
	"time"
)

// 本文件实现图形验证码的生成（设计文档第 6.1 节，T4）：答案只以 HMAC 存入 Valkey，一次性使用。

// CaptchaView 是新生成的验证码（不含答案）。
type CaptchaView struct {
	ID          string
	Image       []byte
	ContentType string
	ExpireAt    time.Time
}

// GenerateCaptcha 生成验证码：来源不可信时按对端地址限流（未知来源），可信时按客户端 IP 限流；答案的 HMAC 保存
// captcha.ttl。Valkey 不可用时返回 UNAVAILABLE（验证码无法校验，不发放）。
func (uc *AuthUsecase) GenerateCaptcha(ctx context.Context, client ClientMeta) (*CaptchaView, error) {
	var err error
	if client.Trusted {
		err = uc.d.Limiter.AllowCaptcha(ctx, client.IP)
	} else {
		err = uc.d.Limiter.AllowUntrusted(ctx, client.Peer)
	}
	if err != nil {
		return nil, err
	}
	c, err := uc.d.Captchas.New()
	if err != nil {
		return nil, err
	}
	if err := uc.d.LoginState.SaveCaptcha(ctx, c.ID, c.Answer, uc.d.CaptchaTTL); err != nil {
		if IsStateUnavailable(err) {
			uc.d.Metrics.ValkeyFallback(authFallbackLoginState)
			return nil, ErrUnavailable.WithCause(err)
		}
		return nil, err
	}
	return &CaptchaView{
		ID: c.ID, Image: c.Image, ContentType: c.ContentType, ExpireAt: uc.d.Clock.Now().Add(uc.d.CaptchaTTL),
	}, nil
}
