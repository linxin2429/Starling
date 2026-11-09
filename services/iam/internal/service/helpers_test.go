package service

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/structpb"

	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/pagination"
	"github.com/dengxinlin/iot-platform/pkg/principal"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz/mock"
)

func TestResolveMask(t *testing.T) {
	t.Parallel()
	msg := &iamv1.SecurityPolicy{
		LockoutPolicy: &iamv1.SecurityPolicy_LockoutPolicy{MaxFailures: 5},
		Etag:          "e",
	}
	allowed := []string{"password_policy", "lockout_policy", "login_ip_allowlist"}

	got, err := ResolveMask(nil, msg, allowed...)
	require.NoError(t, err)
	assert.Equal(t, []string{"lockout_policy"}, got, "隐式掩码只取已设置且可更新的字段")

	got, err = ResolveMask(&fieldmaskpb.FieldMask{Paths: []string{"*"}}, msg, allowed...)
	require.NoError(t, err)
	assert.Equal(t, []string{"lockout_policy", "login_ip_allowlist", "password_policy"}, got)

	got, err = ResolveMask(&fieldmaskpb.FieldMask{Paths: []string{
		"lockout_policy.max_failures", "login_ip_allowlist", "lockout_policy.max_failures",
	}}, msg, allowed...)
	require.NoError(t, err)
	assert.Equal(t, []string{"lockout_policy.max_failures", "login_ip_allowlist"}, got)
	assert.True(t, MaskHas(got, "lockout_policy"))
	assert.True(t, MaskHas(got, "lockout_policy.max_failures"))
	assert.False(t, MaskHas(got, "password_policy"))
	assert.True(t, MaskHas([]string{"lockout_policy"}, "lockout_policy.lock_duration"))

	for _, bad := range [][]string{{"etag"}, {"name"}, {"nope"}, {"lockout_policy.nope"}, {"*", "etag"}} {
		_, err := ResolveMask(&fieldmaskpb.FieldMask{Paths: bad}, msg, allowed...)
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), "%v", bad)
	}
	got, err = ResolveMask(nil, &iamv1.SecurityPolicy{}, allowed...)
	require.NoError(t, err)
	assert.Empty(t, got)
}

var filterFields = map[string]FilterField{
	"state":       {},
	"code":        {Prefix: true},
	"create_time": {Ordered: true},
}

func TestParseFilter(t *testing.T) {
	t.Parallel()
	got, err := ParseFilter(`state = STATE_ACTIVE AND code = "acme*"   create_time >= "2026-11-01T00:00:00Z" create_time<"x y"`,
		filterFields)
	require.NoError(t, err)
	assert.Equal(t, []biz.FilterCondition{
		{Field: "state", Op: biz.OpEq, Value: "STATE_ACTIVE"},
		{Field: "code", Op: biz.OpEq, Value: "acme", Prefix: true},
		{Field: "create_time", Op: biz.OpGe, Value: "2026-11-01T00:00:00Z"},
		{Field: "create_time", Op: biz.OpLt, Value: "x y"},
	}, got)

	got, err = ParseFilter(`code="a\"b\\c" state!=X create_time<=1 create_time>2`, filterFields)
	require.NoError(t, err)
	assert.Equal(t, `a"b\c`, got[0].Value)
	assert.Equal(t, biz.OpNe, got[1].Op)
	assert.Equal(t, biz.OpLe, got[2].Op)
	assert.Equal(t, biz.OpGt, got[3].Op)

	got, err = ParseFilter("   ", filterFields)
	require.NoError(t, err)
	assert.Empty(t, got)

	for _, bad := range []string{
		"nope = 1", "state", "state = ", `state = "unterminated`, "state > 1", "state = a*", "code != a*",
		`code = "a*b*"`, "state = 1 OR code = 2", "NOT state = 1", "(state = 1)", "-state = 1", "state ~ 1",
		"state = " + string(make([]byte, 300)), "state=1 state=1 state=1 state=1 state=1 state=1 state=1 state=1 " +
			"state=1 state=1 state=1",
	} {
		_, err := ParseFilter(bad, filterFields)
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), bad)
	}
}

func FuzzParseFilter(f *testing.F) {
	for _, seed := range []string{`state = STATE_ACTIVE AND code = "acme*"`, `create_time >= "2026"`, `"`, "AND", "a=b"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, s string) {
		conds, err := ParseFilter(s, filterFields)
		if err != nil {
			require.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
			return
		}
		require.LessOrEqual(t, len(conds), maxFilterConditions)
		for _, c := range conds {
			require.Contains(t, filterFields, c.Field)
			require.LessOrEqual(t, len(c.Value), maxFilterValueLen)
			if c.Prefix {
				require.True(t, filterFields[c.Field].Prefix)
			}
		}
	})
}

func TestParseOrderBy(t *testing.T) {
	t.Parallel()
	got, err := ParseOrderBy(" create_time desc, code ", "create_time", "code")
	require.NoError(t, err)
	assert.Equal(t, []biz.OrderField{{Field: "create_time", Desc: true}, {Field: "code"}}, got)
	got, err = ParseOrderBy("code ASC", "code")
	require.NoError(t, err)
	assert.Equal(t, []biz.OrderField{{Field: "code"}}, got)
	got, err = ParseOrderBy("", "code")
	require.NoError(t, err)
	assert.Nil(t, got)
	for _, bad := range []string{"nope", "code up", "code desc extra", ","} {
		_, err := ParseOrderBy(bad, "code")
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), bad)
	}
}

func TestPager(t *testing.T) {
	t.Parallel()
	p, err := NewPager("0123456789abcdef0123456789abcdef", "fedcba9876543210fedcba9876543210")
	require.NoError(t, err)
	_, err = NewPager("short", "")
	require.Error(t, err)

	pg, err := p.Resolve(pagination.Request{PageSize: 2}, "tenants", "t1")
	require.NoError(t, err)
	assert.Equal(t, biz.Page{Offset: 0, Limit: 3}, pg.Biz())
	assert.Equal(t, int32(2), pg.Size())
	rows, next, err := Finish(p, pg, []int{1, 2, 3})
	require.NoError(t, err)
	assert.Equal(t, []int{1, 2}, rows)
	require.NotEmpty(t, next)

	pg, err = p.Resolve(pagination.Request{PageSize: 2, PageToken: next}, "tenants", "t1")
	require.NoError(t, err)
	assert.Equal(t, int64(2), pg.Biz().Offset)
	rows, next, err = Finish(p, pg, []int{3})
	require.NoError(t, err)
	assert.Equal(t, []int{3}, rows)
	assert.Empty(t, next)

	_, err = p.Resolve(pagination.Request{PageToken: "garbage"}, "tenants", "t1")
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
}

func TestCallerFrom(t *testing.T) {
	t.Parallel()
	_, err := CallerFrom(context.Background())
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
	_, err = CallerFrom(principal.WithPrincipal(context.Background(), &principal.Principal{Type: principal.TypeService}))
	assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))

	tid := uuid.New()
	c, err := CallerFrom(principal.WithPrincipal(context.Background(), &principal.Principal{
		Type: principal.TypeUser, ID: "u", TenantID: tid.String(), PlatformAdmin: true,
		HomeTenantID: biz.PlatformTenantID.String(),
	}))
	require.NoError(t, err)
	assert.Equal(t, tid, c.TenantID)
	assert.True(t, c.IsPlatformAdmin())
	assert.True(t, c.IsPlatformTenantUser(), "代租户的平台管理员是平台人员")
	c.Principal = &principal.Principal{Type: principal.TypeUser, TenantID: tid.String()}
	assert.False(t, c.IsPlatformTenantUser())
	assert.False(t, c.IsPlatformAdmin())

	_, err = ParseID("bad", biz.ErrUserNotFound)
	require.ErrorIs(t, err, biz.ErrUserNotFound)
	id, err := ParseID(tid.String(), biz.ErrUserNotFound)
	require.NoError(t, err)
	assert.Equal(t, tid, id)
}

type sample struct{ name string }

func TestAuditCodec(t *testing.T) {
	t.Parallel()
	c := NewAuditCodec()
	RegisterAuditValue(c, func(s *sample) proto.Message { return structpb.NewStringValue(s.name) })
	m, err := c.EncodeAuditValue(&sample{name: "x"})
	require.NoError(t, err)
	assert.Equal(t, "x", m.(*structpb.Value).GetStringValue())
	d := durationpb.New(1)
	m, err = c.EncodeAuditValue(d)
	require.NoError(t, err)
	assert.Same(t, d, m, "proto 消息原样返回")
	_, err = c.EncodeAuditValue(sample{})
	require.Error(t, err, "未注册的类型")
}

func TestInternalResolveRolePermissions(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	repo := mock.NewMockVersionRepo(ctrl)
	roles := mock.NewMockRolePermissionReader(ctrl)
	svc := NewInternalService(biz.NewRoleResolver(snapshotTx{}, roles, repo))
	tid := uuid.New()
	repo.EXPECT().GetTenantSetting(gomock.Any(), tid).Return(&biz.TenantSetting{PermVersion: 3}, nil)
	roles.EXPECT().RolePermissionsByCode(gomock.Any(), tid, "ops").Return([]string{"a:b:c"}, nil)
	resp, err := svc.ResolveRolePermissions(t.Context(), &iamv1.ResolveRolePermissionsRequest{TenantId: tid.String(), Role: "ops"})
	require.NoError(t, err)
	assert.Equal(t, []string{"a:b:c"}, resp.GetPermissions())
	assert.Equal(t, int64(3), resp.GetPermVersion())

	_, err = svc.ResolveRolePermissions(t.Context(), &iamv1.ResolveRolePermissionsRequest{TenantId: "bad", Role: "ops"})
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	repo.EXPECT().GetTenantSetting(gomock.Any(), tid).Return(nil, biz.ErrTenantNotFound)
	_, err = svc.ResolveRolePermissions(t.Context(), &iamv1.ResolveRolePermissionsRequest{TenantId: tid.String(), Role: "ops"})
	require.ErrorIs(t, err, biz.ErrTenantNotFound)
}

type snapshotTx struct{}

func (snapshotTx) InTx(ctx context.Context, _ uuid.UUID, fn func(context.Context) error) error {
	return fn(ctx)
}

func (snapshotTx) InSnapshot(ctx context.Context, _ uuid.UUID, fn func(context.Context) error) error {
	return fn(ctx)
}
