package biz_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
	"github.com/linxin2429/Starling/services/apigw/internal/biz/mock"
)

func TestSelectCredential(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name          string
		authz, ak     bool
		want          biz.Credential
		wantErr       error
		wantAuthLabel string
	}{
		{"没有凭据", false, false, biz.CredentialNone, biz.ErrUnauthenticated, biz.AuthJWT},
		{"Bearer", true, false, biz.CredentialBearer, nil, biz.AuthJWT},
		{"AK/SK", false, true, biz.CredentialAccessKey, nil, biz.AuthAKSK},
		{"两者并存", true, true, biz.CredentialBearer, biz.ErrCredentialConflict, biz.AuthJWT},
	}
	for _, c := range cases {
		got, err := biz.SelectCredential(c.authz, c.ak)
		assert.Equal(t, c.want, got, c.name)
		assert.Equal(t, c.wantAuthLabel, got.Auth(), c.name)
		if c.wantErr == nil {
			assert.NoError(t, err, c.name)
			continue
		}
		assert.ErrorIs(t, err, c.wantErr, c.name)
		assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err), c.name)
	}
}

func sampleToken() biz.UserToken {
	now := time.Date(2026, 12, 5, 8, 0, 0, 0, time.UTC)
	return biz.UserToken{
		Subject: "u1", TenantID: "t1", SessionID: "s1", Roles: []string{"admin"}, DataScope: principal.ScopeOrg,
		OrgIDs: []string{"d1"}, PermVersion: 7, UserVersion: 3, PlatformAdmin: true,
		IssuedAt: now, ExpiresAt: now.Add(15 * time.Minute),
	}
}

func TestUserTokenPrincipal(t *testing.T) {
	t.Parallel()
	tok := sampleToken()
	p := tok.Principal()
	assert.Equal(t, &principal.Principal{
		Type: principal.TypeUser, ID: "u1", TenantID: "t1", PlatformAdmin: true, Roles: []string{"admin"},
		DataScope: principal.ScopeOrg, OrgIDs: []string{"d1"}, SessionID: "s1", PermVersion: 7,
	}, p)
	p.Roles[0], p.OrgIDs[0] = "x", "y"
	assert.Equal(t, "admin", tok.Roles[0], "主体的切片是副本")
	assert.Equal(t, "d1", tok.OrgIDs[0])
}

func TestAuthenticateUser(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	req := biz.UserRequest{Token: "tok", Method: "GET", Route: route("GET", "/api/v1/users", "/a.B/C")}
	errBoom := errors.New("boom")
	want := sampleToken().Principal()
	cases := []struct {
		name    string
		req     biz.UserRequest
		setup   func(v *mock.MockUserTokenVerifier, g *mock.MockUserGuard)
		want    *principal.Principal
		wantErr error
		code    errorx.Code
	}{
		{
			name: "不是 Bearer 形式", req: biz.UserRequest{}, setup: func(*mock.MockUserTokenVerifier, *mock.MockUserGuard) {},
			wantErr: biz.ErrTokenInvalid,
		},
		{
			name: "签名校验失败不进入状态判定", req: req,
			setup: func(v *mock.MockUserTokenVerifier, _ *mock.MockUserGuard) {
				v.EXPECT().Verify(ctx, "tok").Return(biz.UserToken{}, biz.ErrTokenExpired)
			},
			wantErr: biz.ErrTokenExpired,
		},
		{
			name: "状态判定失败", req: req,
			setup: func(v *mock.MockUserTokenVerifier, g *mock.MockUserGuard) {
				v.EXPECT().Verify(ctx, "tok").Return(sampleToken(), nil)
				g.EXPECT().Check(ctx, sampleToken(), req).Return(nil, biz.ErrSessionRevoked)
			},
			wantErr: biz.ErrSessionRevoked,
		},
		{
			name: "状态判定没有返回主体按实现缺陷拒绝", req: req,
			setup: func(v *mock.MockUserTokenVerifier, g *mock.MockUserGuard) {
				v.EXPECT().Verify(ctx, "tok").Return(sampleToken(), nil)
				g.EXPECT().Check(ctx, sampleToken(), req).Return(nil, nil)
			},
			code: errorx.CodeInternal,
		},
		{
			name: "校验器的其他错误原样返回", req: req,
			setup: func(v *mock.MockUserTokenVerifier, _ *mock.MockUserGuard) {
				v.EXPECT().Verify(ctx, "tok").Return(biz.UserToken{}, errBoom)
			},
			wantErr: errBoom,
		},
		{
			name: "通过", req: req,
			setup: func(v *mock.MockUserTokenVerifier, g *mock.MockUserGuard) {
				v.EXPECT().Verify(ctx, "tok").Return(sampleToken(), nil)
				g.EXPECT().Check(ctx, sampleToken(), req).Return(want, nil)
			},
			want: want,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			ctrl := gomock.NewController(t)
			v, g := mock.NewMockUserTokenVerifier(ctrl), mock.NewMockUserGuard(ctrl)
			c.setup(v, g)
			a, err := biz.NewAuthenticator(v, g)
			require.NoError(t, err)
			p, err := a.AuthenticateUser(ctx, c.req)
			switch {
			case c.wantErr != nil:
				require.ErrorIs(t, err, c.wantErr)
				assert.Nil(t, p)
			case c.code != errorx.CodeOK:
				assert.Equal(t, c.code, errorx.CodeOf(err))
				assert.Nil(t, p)
			default:
				require.NoError(t, err)
				assert.Same(t, c.want, p)
			}
		})
	}
	_, err := biz.NewAuthenticator(nil, nil)
	assert.Error(t, err)
}

func TestAuthResultOf(t *testing.T) {
	t.Parallel()
	cases := []struct {
		err  error
		want string
	}{
		{nil, biz.ResultOK},
		{biz.ErrUnauthenticated, biz.ResultMissing},
		{biz.ErrCredentialConflict, biz.ResultMissing},
		{biz.ErrTokenInvalid.WithCause(errors.New("签名")), biz.ResultTokenInvalid},
		{biz.ErrTokenExpired, biz.ResultTokenExpired},
		{biz.ErrSessionRevoked, biz.ResultSessionRevoked},
		{biz.ErrTokenRefreshRequired, biz.ResultRefreshRequired},
		{biz.ErrTenantDisabled, biz.ResultTenantDisabled},
		{biz.ErrTenantMismatch, biz.ResultTenantMismatch},
		{biz.ErrTenantHeaderInvalid, biz.ResultTenantMismatch},
		{fmt.Errorf("x: %w", biz.ErrTenantHeaderInvalid), biz.ResultTenantMismatch},
		{errorx.InvalidArgument(errorx.ReasonInvalidArgument, "其他参数错误"), biz.ResultUnavailable},
		{biz.ErrTenantNotFound.WithMetadata(biz.MetadataTenantID, "t"), biz.ResultTenantNotFound},
		{biz.ErrTenantUnknown, biz.ResultTenantUnknown},
		{fmt.Errorf("回源超时: %w", biz.ErrTenantUnknown.WithMetadata("k", "v")), biz.ResultTenantUnknown},
		{biz.ErrSignatureInvalid, biz.ResultSignatureInvalid},
		{biz.ErrSignatureExpired, biz.ResultSignatureExpired},
		{biz.ErrNonceReplayed, biz.ResultNonceReplayed},
		{biz.ErrAppIPDenied, biz.ResultIPDenied},
		{biz.ErrStateUnavailable, biz.ResultUnavailable},
		{context.Canceled, biz.ResultUnavailable},
		{errors.New("其他"), biz.ResultUnavailable},
	}
	for _, c := range cases {
		got := biz.AuthResultOf(c.err)
		assert.Equal(t, c.want, got, "%v", c.err)
		assert.Contains(t, biz.AuthResults, got)
	}
	assert.False(t, biz.IsTenantUnknown(biz.ErrStateUnavailable), "同为 UNAVAILABLE 但不是租户未知")
	assert.Equal(t, "1", biz.ErrStateUnavailable.Metadata()[biz.MetadataRetryAfterSeconds])
	assert.Equal(t, "1", biz.ErrTenantUnknown.Metadata()[biz.MetadataRetryAfterSeconds])
}
