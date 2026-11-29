package service

import (
	"google.golang.org/protobuf/types/known/timestamppb"

	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// authTokenType 是访问令牌的类型（AuthTokens.token_type）。
const authTokenType = "Bearer"

// authTokensToProto 把签发结果转换为 API 表示（session 为 users/{user}/sessions/{session}）。
func authTokensToProto(t *biz.IssuedTokens) *iamv1.AuthTokens {
	out := &iamv1.AuthTokens{
		AccessToken: t.AccessToken, TokenType: authTokenType,
		AccessTokenExpireTime: timestamppb.New(t.AccessExpireAt), RefreshToken: t.RefreshToken,
		RefreshTokenExpireTime: timestamppb.New(t.RefreshExpireAt),
		Session:                userNamePrefix + t.UserID.String() + "/sessions/" + t.SessionID.String(),
	}
	if t.PasswordExpireAt != nil {
		out.PasswordExpireTime = timestamppb.New(*t.PasswordExpireAt)
	}
	return out
}

// captchaToProto 把验证码转换为 API 表示。
func captchaToProto(c *biz.CaptchaView) *iamv1.GenerateCaptchaResponse {
	return &iamv1.GenerateCaptchaResponse{
		CaptchaId: c.ID, Image: c.Image, ImageContentType: c.ContentType, ExpireTime: timestamppb.New(c.ExpireAt),
	}
}
