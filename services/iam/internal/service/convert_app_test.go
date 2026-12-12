package service

import (
	"net/netip"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

var (
	appSvcNow   = time.Date(2026, 11, 29, 8, 0, 0, 0, time.UTC)
	appSvcID    = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000e1")
	appSvcOwner = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000e2")
	appSvcRole  = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000c5")
	appSvcKey   = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000f1")
)

// appSvcView 返回完整的应用视图。
func appSvcView() *biz.AppView {
	return &biz.AppView{App: &biz.App{
		ID: appSvcID, TenantID: userTestTenant, DisplayName: "订单同步", Description: "d", State: biz.AppStateDisabled,
		Scopes:      []string{"device:*:read"},
		IPAllowlist: []netip.Prefix{netip.MustParsePrefix("10.0.0.0/8"), netip.MustParsePrefix("2001:db8::/32")},
		RateLimit:   &biz.AppRateLimit{RPS: 10, Burst: 20}, OwnerUserID: appSvcOwner, Revision: 5, CreatedAt: appSvcNow,
		UpdatedAt: appSvcNow.Add(time.Hour),
	}, RoleIDs: []uuid.UUID{appSvcRole}}
}

func TestAppToProto(t *testing.T) {
	t.Parallel()
	v := appSvcView()
	want := &iamv1.App{
		Name: "apps/" + appSvcID.String(), DisplayName: "订单同步", Description: "d", State: iamv1.App_STATE_DISABLED,
		Roles: []string{"roles/" + appSvcRole.String()}, Scopes: []string{"device:*:read"},
		IpAllowlist: []string{"10.0.0.0/8", "2001:db8::/32"},
		RateLimit:   &iamv1.App_RateLimit{RequestsPerSecond: 10, Burst: 20}, Owner: "users/" + appSvcOwner.String(),
		CreateTime: timestamppb.New(appSvcNow), UpdateTime: timestamppb.New(appSvcNow.Add(time.Hour)), Etag: `"5"`,
	}
	assert.True(t, proto.Equal(want, appToProto(v)), "%v", appToProto(v))

	// 往返：转换回创建输入后字段一致。
	in, err := appCreateFromProto(want)
	require.NoError(t, err)
	assert.Equal(t, biz.AppCreate{
		DisplayName: "订单同步", Description: "d", RoleIDs: []uuid.UUID{appSvcRole}, Scopes: []string{"device:*:read"},
		IPAllowlist: []string{"10.0.0.0/8", "2001:db8::/32"}, RateLimit: &biz.AppRateLimit{RPS: 10, Burst: 20},
		OwnerID: appSvcOwner,
	}, in)

	v.App.RateLimit, v.App.State = nil, biz.AppStateActive
	got := appToProto(v)
	assert.Nil(t, got.GetRateLimit(), "未设置限流时省略")
	assert.Equal(t, iamv1.App_STATE_ACTIVE, got.GetState())
	assert.Equal(t, iamv1.App_STATE_UNSPECIFIED, appStateToProto("bad"))
}

func TestAccessKeyToProto(t *testing.T) {
	t.Parallel()
	exp := appSvcNow.Add(time.Hour)
	k := &biz.AccessKey{ID: appSvcKey, AppID: appSvcID, AccessKeyID: "ak1-x", CreatedAt: appSvcNow}
	got := accessKeyToProto(&biz.AccessKeyView{Key: k, Secret: "sk"})
	assert.True(t, proto.Equal(&iamv1.AccessKey{
		Name: "apps/" + appSvcID.String() + "/accessKeys/" + appSvcKey.String(), AccessKeyId: "ak1-x",
		SecretAccessKey: "sk", State: iamv1.AccessKey_STATE_ACTIVE, CreateTime: timestamppb.New(appSvcNow),
	}, got), "%v", got)

	k.ExpireAt = &exp
	got = accessKeyToProto(&biz.AccessKeyView{Key: k, Expired: true})
	assert.Empty(t, got.GetSecretAccessKey())
	assert.Equal(t, iamv1.AccessKey_STATE_EXPIRED, got.GetState())
	assert.True(t, got.GetExpireTime().AsTime().Equal(exp))
}

func TestAppParseAccessKeyName(t *testing.T) {
	t.Parallel()
	app, id, err := appParseAccessKeyName("apps/" + appSvcID.String() + "/accessKeys/" + appSvcKey.String())
	require.NoError(t, err)
	assert.Equal(t, appSvcID, app)
	assert.Equal(t, appSvcKey, id)
	for _, name := range []string{
		"", "apps/" + appSvcID.String(), "users/" + appSvcID.String() + "/accessKeys/" + appSvcKey.String(),
		"apps/bad/accessKeys/" + appSvcKey.String(), "apps/" + appSvcID.String() + "/accessKeys/bad",
		"apps/" + appSvcID.String() + "/keys/" + appSvcKey.String(),
	} {
		_, _, err := appParseAccessKeyName(name)
		require.ErrorIs(t, err, biz.ErrAccessKeyNotFound, name)
		assert.Empty(t, errorx.From(err).Metadata(), "ACCESS_KEY_NOT_FOUND 不带 metadata：%s", name)
	}
	// uuid.Nil 格式合法，交给 biz 查询（应用不存在时由仓储返回 APP_NOT_FOUND）。
	app, id, err = appParseAccessKeyName("apps/" + uuid.Nil.String() + "/accessKeys/" + appSvcKey.String())
	require.NoError(t, err)
	assert.Equal(t, uuid.Nil, app)
	assert.Equal(t, appSvcKey, id)
}

func TestAccessKeyCreateFromProto(t *testing.T) {
	t.Parallel()
	exp := appSvcNow.Add(time.Hour)
	assert.Equal(t, biz.AccessKeyCreate{AppID: appSvcID}, accessKeyCreateFromProto(appSvcID, &iamv1.AccessKey{}))
	in := accessKeyCreateFromProto(appSvcID, &iamv1.AccessKey{
		ExpireTime: timestamppb.New(exp), Ttl: durationpb.New(2 * time.Hour),
	})
	require.NotNil(t, in.ExpireAt)
	require.NotNil(t, in.TTL)
	assert.True(t, in.ExpireAt.Equal(exp))
	assert.Equal(t, 2*time.Hour, *in.TTL, "二选一由 biz 判定，转换时原样保留")

	// 只带 ttl（或只带 expire_time）的请求通过 protovalidate；ttl 越界被拒。
	v, err := protovalidate.New()
	require.NoError(t, err)
	parent := "apps/" + uuid.NewString()
	for _, k := range []*iamv1.AccessKey{
		{Ttl: durationpb.New(time.Hour)}, {ExpireTime: timestamppb.New(exp)}, {},
	} {
		require.NoError(t, v.Validate(&iamv1.CreateAccessKeyRequest{Parent: parent, AccessKey: k}), "%v", k)
	}
	for _, ttl := range []time.Duration{0, biz.MaxAccessKeyLifetime + time.Second} {
		err := v.Validate(&iamv1.CreateAccessKeyRequest{Parent: parent, AccessKey: &iamv1.AccessKey{Ttl: durationpb.New(ttl)}})
		require.Error(t, err, ttl)
	}
	require.Error(t, v.Validate(&iamv1.CreateAccessKeyRequest{Parent: parent}), "access_key 必填")
}

func TestAppParseNames(t *testing.T) {
	t.Parallel()
	id, err := appParseName("apps/" + appSvcID.String())
	require.NoError(t, err)
	assert.Equal(t, appSvcID, id)
	id, err = appParseName("apps/" + uuid.Nil.String())
	require.NoError(t, err, "uuid.Nil 格式合法，交给 biz 查询")
	assert.Equal(t, uuid.Nil, id)
	for name, raw := range map[string]string{"apps/bad": "bad", "roles/" + appSvcID.String(): "roles/" + appSvcID.String()} {
		_, err := appParseName(name)
		require.ErrorIs(t, err, biz.ErrAppNotFound)
		assert.Equal(t, raw, errorx.From(err).Metadata()["app_id"])
	}
	_, err = appParseRoles([]string{"roles/" + appSvcRole.String(), "roles/bad"})
	require.ErrorIs(t, err, biz.ErrRoleNotFound)
	assert.Equal(t, "bad", errorx.From(err).Metadata()["role"])

	_, err = appCreateFromProto(&iamv1.App{Roles: []string{"x"}})
	require.ErrorIs(t, err, biz.ErrRoleNotFound)
	_, err = appCreateFromProto(&iamv1.App{Owner: "users/bad"})
	require.ErrorIs(t, err, biz.ErrUserNotFound)
	assert.Equal(t, "bad", errorx.From(err).Metadata()["user_id"])
	in, err := appCreateFromProto(&iamv1.App{DisplayName: "x"})
	require.NoError(t, err)
	assert.Equal(t, uuid.Nil, in.OwnerID, "未指定负责人")
	assert.Nil(t, in.RateLimit)
}

func TestAppUpdateFromProto(t *testing.T) {
	t.Parallel()
	a := appToProto(appSvcView())
	in, err := appUpdateFromProto(a, appUpdatableFields)
	require.NoError(t, err)
	assert.Equal(t, biz.AppUpdate{
		DisplayName: proto.String("订单同步"), Description: proto.String("d"), RoleIDs: &[]uuid.UUID{appSvcRole},
		Scopes: &[]string{"device:*:read"}, IPAllowlist: &[]string{"10.0.0.0/8", "2001:db8::/32"}, SetRateLimit: true,
		RateLimit: &biz.AppRateLimit{RPS: 10, Burst: 20}, OwnerID: &appSvcOwner,
	}, in)

	// 掩码中的字段一律视为显式提供：空值交给 biz 判定（清空 scopes / 白名单 / 限流，roles 与 owner 为空报错）。
	in, err = appUpdateFromProto(&iamv1.App{}, []string{"scopes", "ip_allowlist", "rate_limit", "owner", "roles"})
	require.NoError(t, err)
	assert.Equal(t, &[]string{}, in.Scopes)
	assert.Equal(t, &[]string{}, in.IPAllowlist)
	assert.True(t, in.SetRateLimit)
	assert.Nil(t, in.RateLimit)
	assert.Equal(t, uuid.Nil, *in.OwnerID)
	assert.Empty(t, *in.RoleIDs)

	in, err = appUpdateFromProto(a, []string{"description"})
	require.NoError(t, err)
	assert.Equal(t, biz.AppUpdate{Description: proto.String("d")}, in, "只有掩码中的字段")

	for _, mask := range [][]string{{"rate_limit.burst"}, {"description", "rate_limit.requests_per_second"}} {
		_, err := appUpdateFromProto(a, mask)
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), "%v", mask)
		assert.Contains(t, errorx.From(err).Metadata(), "field.update_mask")
	}
	_, err = appUpdateFromProto(&iamv1.App{Roles: []string{"roles/x"}}, []string{"roles"})
	require.ErrorIs(t, err, biz.ErrRoleNotFound)
	_, err = appUpdateFromProto(&iamv1.App{Owner: "users/x"}, []string{"owner"})
	require.ErrorIs(t, err, biz.ErrUserNotFound)
}

// TestAppUpdateRequestsValidate 覆盖「只带单个字段的 PATCH 通过 protovalidate」（设计第 9.1 节）。
func TestAppUpdateRequestsValidate(t *testing.T) {
	t.Parallel()
	v, err := protovalidate.New()
	require.NoError(t, err)
	name := "apps/" + uuid.NewString()
	for _, tc := range []struct {
		field string
		app   *iamv1.App
	}{
		{"display_name", &iamv1.App{Name: name, DisplayName: "新名"}},
		{"description", &iamv1.App{Name: name, Description: "描述"}},
		{"roles", &iamv1.App{Name: name, Roles: []string{"roles/" + uuid.NewString()}}},
		{"owner", &iamv1.App{Name: name, Owner: "users/" + uuid.NewString()}},
		{"rate_limit", &iamv1.App{Name: name, RateLimit: &iamv1.App_RateLimit{RequestsPerSecond: 5}}},
		{"rate_limit", &iamv1.App{Name: name}},
	} {
		req := &iamv1.UpdateAppRequest{App: tc.app, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{tc.field}}}
		require.NoError(t, v.Validate(req), tc.field)
		mask, err := aip.ResolveMask(req.GetUpdateMask(), req.GetApp(), appUpdatableFields...)
		require.NoError(t, err)
		assert.Equal(t, []string{tc.field}, mask)
	}
	// rate_limit 的子路径能通过 ResolveMask，由 appUpdateFromProto 拒绝。
	mask, err := aip.ResolveMask(&fieldmaskpb.FieldMask{Paths: []string{"rate_limit.burst"}}, &iamv1.App{}, appUpdatableFields...)
	require.NoError(t, err)
	_, err = appUpdateFromProto(&iamv1.App{}, mask)
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	for _, bad := range []string{"name", "state", "etag", "create_time"} {
		_, err := aip.ResolveMask(&fieldmaskpb.FieldMask{Paths: []string{bad}}, &iamv1.App{}, appUpdatableFields...)
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), bad)
	}
}

func TestRegisterAppAudit(t *testing.T) {
	t.Parallel()
	c := aip.NewCodec("审计值")
	RegisterAppAudit(c)
	m, err := c.Encode(appSvcView())
	require.NoError(t, err)
	assert.Equal(t, "订单同步", m.(*iamv1.App).GetDisplayName())
	m, err = c.Encode(&biz.AccessKeyView{Key: &biz.AccessKey{ID: appSvcKey, AppID: appSvcID}})
	require.NoError(t, err)
	assert.Empty(t, m.(*iamv1.AccessKey).GetSecretAccessKey())
}
