package service

import (
	"context"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/principal"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz/mock"
)

var (
	accountSvcTenant  = uuid.MustParse("01900000-0000-7000-8000-0000000000a1")
	accountSvcUser    = uuid.MustParse("01900000-0000-7000-8000-0000000000a2")
	accountSvcSession = uuid.MustParse("01900000-0000-7000-8000-0000000000a3")
)

// TestAccountRequestsValidate 断言 AccountService 请求的 protovalidate 规则：只带单个字段的 PATCH 通过（用户消息的其他
// 字段为零值不触发校验）、邮箱 / 手机号格式、资源名常量、新口令长度、会话资源名格式。
func TestAccountRequestsValidate(t *testing.T) {
	t.Parallel()
	v, err := protovalidate.New()
	require.NoError(t, err)
	mask := func(p ...string) *fieldmaskpb.FieldMask { return &fieldmaskpb.FieldMask{Paths: p} }
	sessionName := "users/" + accountSvcUser.String() + "/sessions/" + accountSvcSession.String()
	cases := []struct {
		name string
		msg  proto.Message
		ok   bool
	}{
		{"只有 user.display_name", &iamv1.UpdateAccountRequest{
			Account:    &iamv1.Account{User: &iamv1.User{DisplayName: "Alice"}},
			UpdateMask: mask("user.display_name"),
		}, true},
		{"只有 user.email", &iamv1.UpdateAccountRequest{
			Account: &iamv1.Account{User: &iamv1.User{Email: "alice@example.com"}}, UpdateMask: mask("user.email"),
		}, true},
		{"清空手机号", &iamv1.UpdateAccountRequest{
			Account: &iamv1.Account{User: &iamv1.User{}}, UpdateMask: mask("user.phone"),
		}, true},
		{"邮箱格式非法", &iamv1.UpdateAccountRequest{
			Account: &iamv1.Account{User: &iamv1.User{Email: "not-an-email"}}, UpdateMask: mask("user.email"),
		}, false},
		{"手机号格式非法", &iamv1.UpdateAccountRequest{
			Account: &iamv1.Account{User: &iamv1.User{Phone: "13800000000"}}, UpdateMask: mask("user.phone"),
		}, false},
		{"缺少 account", &iamv1.UpdateAccountRequest{}, false},
		{"GetAccount 资源名", &iamv1.GetAccountRequest{Name: "account"}, true},
		{"GetAccount 资源名非法", &iamv1.GetAccountRequest{Name: "accounts/1"}, false},
		{"改密", &iamv1.ChangeAccountPasswordRequest{
			Name: "account", Password: "p", NewPassword: "N3w-Secret-Kiwi!",
		}, true},
		{"改密新口令过短", &iamv1.ChangeAccountPasswordRequest{
			Name: "account", Password: "p", NewPassword: "short",
		}, false},
		{"改密缺原口令", &iamv1.ChangeAccountPasswordRequest{Name: "account", NewPassword: "N3w-Secret-Kiwi!"}, false},
		{"吊销会话", &iamv1.RevokeAccountSessionRequest{Name: "account", Session: sessionName}, true},
		{"吊销会话资源名非法", &iamv1.RevokeAccountSessionRequest{Name: "account", Session: "sessions/1"}, false},
	}
	for _, c := range cases {
		assert.Equal(t, c.ok, v.Validate(c.msg) == nil, c.name)
	}
}

// TestAccountUpdateFromProto 断言 UpdateAccount 的掩码与 etag：user.<字段> 去掉前缀，user 与 * 表示三者，隐式掩码只取
// 非零字段，掩码内的零值表示清除；其他路径 INVALID_ARGUMENT（field.update_mask）；etag 依次取 account.etag、
// account.user.etag、if-match。
func TestAccountUpdateFromProto(t *testing.T) {
	t.Parallel()
	str := func(s string) *string { return &s }
	user := &iamv1.User{DisplayName: "Alice", Email: "alice@example.com", Etag: `"3"`}
	cases := []struct {
		name    string
		account *iamv1.Account
		paths   []string
		ifMatch string
		want    biz.AccountUpdate
		bad     bool
	}{
		{
			name: "单字段", account: &iamv1.Account{User: user}, paths: []string{"user.display_name"},
			want: biz.AccountUpdate{DisplayName: str("Alice"), ExpectedRevision: 3},
		},
		{
			name: "显式掩码清除手机号", account: &iamv1.Account{User: user}, paths: []string{"user.phone"},
			want: biz.AccountUpdate{Phone: str(""), ExpectedRevision: 3},
		},
		{
			name: "user 表示三者", account: &iamv1.Account{User: user}, paths: []string{"user"},
			want: biz.AccountUpdate{DisplayName: str("Alice"), Email: str("alice@example.com"), Phone: str(""), ExpectedRevision: 3},
		},
		{
			name: "* 表示三者", account: &iamv1.Account{User: user}, paths: []string{"*"},
			want: biz.AccountUpdate{DisplayName: str("Alice"), Email: str("alice@example.com"), Phone: str(""), ExpectedRevision: 3},
		},
		{
			name: "隐式掩码只取非零字段", account: &iamv1.Account{User: user},
			want: biz.AccountUpdate{DisplayName: str("Alice"), Email: str("alice@example.com"), ExpectedRevision: 3},
		},
		{
			name: "account.etag 优先", account: &iamv1.Account{User: user, Etag: `"7"`}, paths: []string{"user.email"},
			ifMatch: `"9"`, want: biz.AccountUpdate{Email: str("alice@example.com"), ExpectedRevision: 7},
		},
		{
			name: "都为空时取 if-match", account: &iamv1.Account{User: &iamv1.User{DisplayName: "A"}},
			paths: []string{"user.display_name"}, ifMatch: `"9"`,
			want: biz.AccountUpdate{DisplayName: str("A"), ExpectedRevision: 9},
		},
		{name: "缺少 user. 前缀", account: &iamv1.Account{User: user}, paths: []string{"display_name"}, bad: true},
		{name: "不可更新的用户字段", account: &iamv1.Account{User: user}, paths: []string{"user.username"}, bad: true},
		{name: "不存在的用户字段", account: &iamv1.Account{User: user}, paths: []string{"user.nope"}, bad: true},
		{name: "账号字段", account: &iamv1.Account{User: user}, paths: []string{"etag"}, bad: true},
		{name: "空的 user. 路径", account: &iamv1.Account{User: user}, paths: []string{"user."}, bad: true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			if c.ifMatch != "" {
				ctx = metadata.NewIncomingContext(ctx, metadata.Pairs("if-match", c.ifMatch))
			}
			req := &iamv1.UpdateAccountRequest{Account: c.account}
			if c.paths != nil {
				req.UpdateMask = &fieldmaskpb.FieldMask{Paths: c.paths}
			}
			got, err := accountUpdateFromProto(ctx, req)
			if c.bad {
				require.Error(t, err)
				assert.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err))
				assert.Contains(t, errorx.From(err).Metadata(), "field.update_mask")
				return
			}
			require.NoError(t, err)
			assert.Equal(t, c.want, got)
		})
	}
	t.Run("etag 无法解析", func(t *testing.T) {
		t.Parallel()
		_, err := accountUpdateFromProto(t.Context(), &iamv1.UpdateAccountRequest{
			Account: &iamv1.Account{User: &iamv1.User{DisplayName: "A"}, Etag: "x"},
		})
		assert.Equal(t, errorx.ReasonConflict, errorx.ReasonOf(err))
	})
	t.Run("没有 user", func(t *testing.T) {
		t.Parallel()
		got, err := accountUpdateFromProto(t.Context(), &iamv1.UpdateAccountRequest{Account: &iamv1.Account{}})
		require.NoError(t, err)
		assert.Equal(t, biz.AccountUpdate{}, got)
	})
}

// TestAccountToProto 断言账号视图的转换：用户（完整邮箱 / 手机号）、租户、角色、权限、数据范围、菜单与 etag。
func TestAccountToProto(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 11, 25, 8, 0, 0, 0, time.UTC)
	v := &biz.AccountView{
		User: &biz.UserView{
			User: &biz.User{
				ID: accountSvcUser, TenantID: accountSvcTenant, Username: "alice", DisplayName: "Alice",
				State: biz.UserActive, Revision: 6, CreatedAt: now, UpdatedAt: now,
			},
			Email: "alice@example.com", Phone: "+8613800000001",
		},
		Tenant: &biz.Tenant{ID: accountSvcTenant, Code: "acme", DisplayName: "Acme"},
		Grant: biz.SubjectGrant{
			RoleCodes: []string{"ops"}, Permissions: []string{"iam:user:read"},
			Scope: biz.ComposedScope{Scope: biz.DataScopeDepartmentAndBelow},
		},
		Menus: []biz.Menu{{Code: "system", Kind: biz.MenuDirectory, Name: biz.I18nText{Zh: "系统", En: "System"}}},
	}
	got := accountToProto(v, "en")
	assert.Equal(t, "account", got.GetName())
	assert.Equal(t, "users/"+accountSvcUser.String(), got.GetUser().GetName())
	assert.Equal(t, "alice@example.com", got.GetUser().GetEmail())
	assert.Equal(t, "+8613800000001", got.GetUser().GetPhone())
	assert.Equal(t, "tenants/"+accountSvcTenant.String(), got.GetTenant())
	assert.Equal(t, "acme", got.GetTenantCode())
	assert.Equal(t, "Acme", got.GetTenantDisplayName())
	assert.Equal(t, []string{"ops"}, got.GetRoleCodes())
	assert.Equal(t, []string{"iam:user:read"}, got.GetPermissions())
	assert.Equal(t, iamv1.DataScope_DATA_SCOPE_DEPARTMENT_AND_BELOW, got.GetDataScope())
	require.Len(t, got.GetMenus(), 1)
	assert.Equal(t, "menus/system", got.GetMenus()[0].GetName())
	assert.Equal(t, "System", got.GetMenus()[0].GetDisplayName())
	assert.Equal(t, `"6"`, got.GetEtag())
	assert.Equal(t, got.GetEtag(), got.GetUser().GetEtag())
}

// TestParseSessionName 断言会话资源名解析：格式非法一律 USER_SESSION_NOT_FOUND（metadata session_id 为会话部分）。
func TestParseSessionName(t *testing.T) {
	t.Parallel()
	u, s := accountSvcUser.String(), accountSvcSession.String()
	uid, sid, err := parseSessionName("users/" + u + "/sessions/" + s)
	require.NoError(t, err)
	assert.Equal(t, accountSvcUser, uid)
	assert.Equal(t, accountSvcSession, sid)
	for name, md := range map[string]string{
		"users/" + u + "/sessions/x":      "x",
		"users/x/sessions/" + s:           s,
		"tenants/" + u + "/sessions/" + s: s,
		"users/" + u:                      "",
		"users/" + u + "/apps/" + s:       "",
		"":                                "",
	} {
		_, _, err := parseSessionName(name)
		assert.Equal(t, errorx.ReasonOf(biz.ErrSessionNotFound), errorx.ReasonOf(err), name)
		assert.Equal(t, map[string]string{"session_id": md}, errorx.From(err).Metadata(), name)
	}
}

// accountSvcCtx 返回本人（租户 accountSvcTenant、会话 accountSvcSession）的用户主体 context。
func accountSvcCtx(t *testing.T) context.Context {
	return principal.WithPrincipal(t.Context(), &principal.Principal{
		Type: principal.TypeUser, ID: accountSvcUser.String(), TenantID: accountSvcTenant.String(),
		SessionID: accountSvcSession.String(),
	})
}

// TestAccountServiceMethods 断言五个方法的错误透传（没有主体 UNAUTHENTICATED）、会话资源名在 biz 之前解析、
// ListAccountSessions 只在当前会话出现在列表中时标出、吊销别人的会话被拒。
func TestAccountServiceMethods(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	tx := mock.NewMockTransactor(ctrl)
	sessions := mock.NewMockSessionRepo(ctrl)
	users := mock.NewMockUserRepo(ctrl)
	clk := clock.NewFake(time.Date(2026, 11, 25, 8, 0, 0, 0, time.UTC))
	auth := biz.NewAuthUsecase(biz.AuthDeps{Tx: tx, Clock: clk})
	svc := NewAccountService(biz.NewAccountUsecase(biz.AccountDeps{
		Tx: tx, Users: users, Sessions: sessions, Auth: auth, Clock: clk,
	}), auth)
	anon := t.Context()
	unauth := errorx.ReasonUnauthenticated
	sessionName := "users/" + accountSvcUser.String() + "/sessions/" + accountSvcSession.String()

	_, err := svc.GetAccount(anon, &iamv1.GetAccountRequest{Name: "account"})
	assert.Equal(t, unauth, errorx.ReasonOf(err))
	_, err = svc.UpdateAccount(anon, &iamv1.UpdateAccountRequest{Account: &iamv1.Account{}})
	assert.Equal(t, unauth, errorx.ReasonOf(err))
	_, err = svc.UpdateAccount(anon, &iamv1.UpdateAccountRequest{
		Account: &iamv1.Account{}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"name"}},
	})
	assert.Equal(t, errorx.ReasonInvalidArgument, errorx.ReasonOf(err), "掩码先于 biz 校验")
	_, err = svc.ChangeAccountPassword(anon, &iamv1.ChangeAccountPasswordRequest{Name: "account"})
	assert.Equal(t, unauth, errorx.ReasonOf(err))
	_, err = svc.ListAccountSessions(anon, &iamv1.ListAccountSessionsRequest{})
	assert.Equal(t, unauth, errorx.ReasonOf(err))
	_, err = svc.RevokeAccountSession(anon, &iamv1.RevokeAccountSessionRequest{Name: "account", Session: sessionName})
	assert.Equal(t, unauth, errorx.ReasonOf(err))
	_, err = svc.RevokeAccountSession(anon, &iamv1.RevokeAccountSessionRequest{Name: "account", Session: "x"})
	assert.Equal(t, errorx.ReasonOf(biz.ErrSessionNotFound), errorx.ReasonOf(err), "资源名非法按会话不存在")

	other := "users/" + uuid.MustParse("01900000-0000-7000-8000-0000000000a9").String() + "/sessions/" +
		accountSvcSession.String()
	_, err = svc.RevokeAccountSession(accountSvcCtx(t), &iamv1.RevokeAccountSessionRequest{Name: "account", Session: other})
	assert.Equal(t, errorx.ReasonOf(biz.ErrSessionNotFound), errorx.ReasonOf(err), "不是本人的会话")

	session := func(id uuid.UUID) *biz.Session {
		return &biz.Session{
			ID: id, TenantID: accountSvcTenant, UserID: accountSvcUser, State: biz.SessionActive,
			IdleExpireAt: clk.Now().Add(time.Hour), AbsoluteExpireAt: clk.Now().Add(2 * time.Hour),
		}
	}
	otherSID := uuid.MustParse("01900000-0000-7000-8000-0000000000b9")
	tx.EXPECT().InSnapshot(gomock.Any(), accountSvcTenant, gomock.Any()).DoAndReturn(
		func(ctx context.Context, _ uuid.UUID, fn func(context.Context) error) error { return fn(ctx) }).Times(2)
	users.EXPECT().GetUser(gomock.Any(), accountSvcTenant, accountSvcUser, biz.LockNone).
		Return(&biz.User{ID: accountSvcUser, TenantID: accountSvcTenant}, nil).Times(2)
	gomock.InOrder(
		sessions.EXPECT().ListUserSessions(gomock.Any(), accountSvcTenant, accountSvcUser, clk.Now(), 50).
			Return([]*biz.Session{session(accountSvcSession)}, nil),
		sessions.EXPECT().ListUserSessions(gomock.Any(), accountSvcTenant, accountSvcUser, clk.Now(), 50).
			Return([]*biz.Session{session(otherSID)}, nil),
	)
	resp, err := svc.ListAccountSessions(accountSvcCtx(t), &iamv1.ListAccountSessionsRequest{})
	require.NoError(t, err)
	require.Len(t, resp.GetSessions(), 1)
	assert.Equal(t, sessionName, resp.GetSessions()[0].GetName())
	assert.Equal(t, iamv1.Session_STATE_ACTIVE, resp.GetSessions()[0].GetState())
	assert.Equal(t, sessionName, resp.GetCurrentSession())

	resp, err = svc.ListAccountSessions(accountSvcCtx(t), &iamv1.ListAccountSessionsRequest{})
	require.NoError(t, err)
	require.Len(t, resp.GetSessions(), 1)
	assert.Empty(t, resp.GetCurrentSession(), "当前会话不在列表中时为空")
}
