package service

import (
	"context"
	"net/netip"
	"strings"

	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/pkg/grpcx"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// AuthService 实现 iot.iam.v1.AuthService：只做 proto ↔ biz 转换与请求来源判定，认证规则在 biz.AuthUsecase。
type AuthService struct {
	iamv1.UnimplementedAuthServiceServer

	auth *biz.AuthUsecase
}

// NewAuthService 创建认证服务。
func NewAuthService(auth *biz.AuthUsecase) *AuthService {
	return &AuthService{auth: auth}
}

// GenerateCaptcha 实现 AuthService。
func (s *AuthService) GenerateCaptcha(ctx context.Context, _ *iamv1.GenerateCaptchaRequest,
) (*iamv1.GenerateCaptchaResponse, error) {
	c, err := s.auth.GenerateCaptcha(ctx, authClientMeta(ctx))
	if err != nil {
		return nil, err
	}
	return captchaToProto(c), nil
}

// Login 实现 AuthService。
func (s *AuthService) Login(ctx context.Context, req *iamv1.LoginRequest) (*iamv1.LoginResponse, error) {
	tokens, err := s.auth.Login(ctx, biz.LoginInput{
		TenantCode: req.GetTenant(), Username: req.GetUsername(), Password: req.GetPassword(),
		CaptchaID: req.GetCaptchaId(), CaptchaAnswer: req.GetCaptchaAnswer(), Client: authClientMeta(ctx),
	})
	if err != nil {
		return nil, err
	}
	return &iamv1.LoginResponse{Tokens: authTokensToProto(tokens)}, nil
}

// RefreshToken 实现 AuthService。
func (s *AuthService) RefreshToken(ctx context.Context, req *iamv1.RefreshTokenRequest,
) (*iamv1.RefreshTokenResponse, error) {
	tokens, err := s.auth.Refresh(ctx, req.GetRefreshToken(), authClientMeta(ctx))
	if err != nil {
		return nil, err
	}
	return &iamv1.RefreshTokenResponse{Tokens: authTokensToProto(tokens)}, nil
}

// Logout 实现 AuthService。
func (s *AuthService) Logout(ctx context.Context, _ *iamv1.LogoutRequest) (*iamv1.LogoutResponse, error) {
	if err := s.auth.Logout(ctx); err != nil {
		return nil, err
	}
	return &iamv1.LogoutResponse{}, nil
}

// ChangeExpiredPassword 实现 AuthService。
func (s *AuthService) ChangeExpiredPassword(ctx context.Context, req *iamv1.ChangeExpiredPasswordRequest,
) (*iamv1.ChangeExpiredPasswordResponse, error) {
	tokens, err := s.auth.ChangeExpiredPassword(ctx, biz.LoginInput{
		TenantCode: req.GetTenant(), Username: req.GetUsername(), Password: req.GetPassword(),
		CaptchaID: req.GetCaptchaId(), CaptchaAnswer: req.GetCaptchaAnswer(), Client: authClientMeta(ctx),
	}, req.GetNewPassword())
	if err != nil {
		return nil, err
	}
	return &iamv1.ChangeExpiredPasswordResponse{Tokens: authTokensToProto(tokens)}, nil
}

// authClientMeta 把 grpcx 的客户端信息转换为领域值：只有 apigw 令牌伴随的客户端信息可信（IP 解析失败按不可信处理，
// User-Agent 去掉按字节截断可能产生的非法 UTF-8）；不可信时只保留对端地址文本，供「未知来源」限流。
func authClientMeta(ctx context.Context) biz.ClientMeta {
	ci := grpcx.ClientInfoFrom(ctx)
	if ci.Trusted {
		if ip, err := netip.ParseAddr(ci.IP); err == nil {
			return biz.ClientMeta{IP: ip.Unmap(), UserAgent: strings.ToValidUTF8(ci.UserAgent, ""), Trusted: true}
		}
	}
	return biz.ClientMeta{Peer: ci.IP}
}
