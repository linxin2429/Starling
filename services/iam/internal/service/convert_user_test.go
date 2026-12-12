package service

import (
	"net/netip"
	"strings"
	"testing"
	"time"

	"buf.build/go/protovalidate"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

var (
	userTestID   = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000b1")
	userTestDept = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000d1")
	userTestRole = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000c1")
	userTestNow  = time.Date(2026, 11, 22, 8, 0, 0, 0, time.UTC)
)

func TestUserToProto(t *testing.T) {
	t.Parallel()
	until := userTestNow.Add(time.Minute)
	v := &biz.UserView{
		User: &biz.User{
			ID: userTestID, Username: "zhang", DisplayName: "张三", DepartmentID: userTestDept, State: biz.UserDisabled,
			PasswordChangeRequired: true, PasswordUpdatedAt: userTestNow, LockedUntil: &until, LastLoginAt: &userTestNow,
			LastLoginIP: netip.MustParseAddr("10.0.0.1"), Revision: 7, CreatedAt: userTestNow, UpdatedAt: userTestNow,
		},
		RoleIDs: []uuid.UUID{userTestRole}, PlatformAdmin: true, Locked: true, Email: "z***@example.com",
	}
	got := userToProto(v)
	assert.Equal(t, "users/"+userTestID.String(), got.GetName())
	assert.Equal(t, "departments/"+userTestDept.String(), got.GetDepartment())
	assert.Equal(t, []string{"roles/" + userTestRole.String()}, got.GetRoles())
	assert.Equal(t, iamv1.User_STATE_DISABLED, got.GetState())
	assert.True(t, got.GetLocked())
	assert.Equal(t, until, got.GetLockExpireTime().AsTime())
	assert.Equal(t, "10.0.0.1", got.GetLastLoginIp())
	assert.Equal(t, `"7"`, got.GetEtag())
	assert.True(t, got.GetPlatformAdmin())
	assert.Equal(t, "z***@example.com", got.GetEmail())
	assert.Empty(t, got.GetPassword())

	// 未锁定、未登录、没有部门。
	v.User.DepartmentID, v.Locked, v.User.LastLoginAt, v.User.LastLoginIP = uuid.Nil, false, nil, netip.Addr{}
	v.User.State = biz.UserActive
	got = userToProto(v)
	assert.Empty(t, got.GetDepartment())
	assert.Nil(t, got.GetLockExpireTime())
	assert.Nil(t, got.GetLastLoginTime())
	assert.Empty(t, got.GetLastLoginIp())
	assert.Equal(t, iamv1.User_STATE_ACTIVE, got.GetState())
	assert.Equal(t, iamv1.User_STATE_UNSPECIFIED, userStateToProto("x"))
	assert.Nil(t, userTimestamp(time.Time{}))
}

func TestUserAuditCodec(t *testing.T) {
	t.Parallel()
	c := aip.NewCodec("审计值")
	RegisterUserAudit(c)
	m, err := c.Encode(&biz.UserView{User: &biz.User{ID: userTestID, Username: "zhang", Revision: 1}})
	require.NoError(t, err)
	assert.Equal(t, "zhang", m.(*iamv1.User).GetUsername())
}

func TestUserMaskMatchesAudit(t *testing.T) {
	t.Parallel()
	for _, s := range []string{"alice@example.com", "+8613800001234", "+12345678", "abcd", "ab", "@x", "a@b"} {
		assert.Equal(t, audit.MaskPII(s), biz.MaskPII(s), s)
	}
}

func TestUserRefs(t *testing.T) {
	t.Parallel()
	id, err := parseUserName("users/" + userTestID.String())
	require.NoError(t, err)
	assert.Equal(t, userTestID, id)
	for bad, meta := range map[string]string{
		"":                                 "",
		"users/x":                          "x",
		"users/" + strings.Repeat("-", 36): strings.Repeat("-", 36),
		"roles/" + userTestID.String():     "roles/" + userTestID.String(),
	} {
		_, err := parseUserName(bad)
		require.ErrorIs(t, err, biz.ErrUserNotFound, bad)
		assert.Equal(t, map[string]string{"user_id": meta}, errorx.From(err).Metadata(), bad)
	}
	dept, err := parseUserDeptRef("")
	require.NoError(t, err)
	assert.Equal(t, uuid.Nil, dept)
	for _, bad := range []string{"departments/x", "roles/" + userTestDept.String(), "departments/" + uuid.Nil.String()} {
		_, err := parseUserDeptRef(bad)
		require.ErrorIs(t, err, biz.ErrDepartmentNotFound, bad)
	}
	_, err = parseUserRoleRefs([]string{"roles/" + userTestRole.String(), "roles/bad"})
	require.ErrorIs(t, err, biz.ErrRoleNotFound)
	assert.Equal(t, map[string]string{"role": "bad"}, errorx.From(err).Metadata())

	_, err = userCreateFromProto(&iamv1.User{Department: "departments/x"})
	require.ErrorIs(t, err, biz.ErrDepartmentNotFound)
	_, err = userCreateFromProto(&iamv1.User{Roles: []string{"x"}})
	require.ErrorIs(t, err, biz.ErrRoleNotFound)
	in, err := userCreateFromProto(&iamv1.User{
		Username: "zhang", Department: "departments/" + userTestDept.String(),
		Roles: []string{"roles/" + userTestRole.String()}, Password: "p", Email: "e", Phone: "p2", DisplayName: "d",
	})
	require.NoError(t, err)
	assert.Equal(t, biz.UserCreate{
		Username: "zhang", DisplayName: "d", Email: "e", Phone: "p2", DepartmentID: userTestDept,
		RoleIDs: []uuid.UUID{userTestRole}, Password: "p",
	}, in)
}

func TestUserUpdateMask(t *testing.T) {
	t.Parallel()
	msg := &iamv1.User{Name: "users/" + userTestID.String(), DisplayName: "x", Department: ""}
	for _, bad := range [][]string{{"username"}, {"roles"}, {"password"}, {"state"}, {"etag"}, {"name"}} {
		_, err := aip.ResolveMask(&fieldmaskpb.FieldMask{Paths: bad}, msg, userUpdatableFields...)
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), "%v", bad)
	}
	mask, err := aip.ResolveMask(nil, msg, userUpdatableFields...)
	require.NoError(t, err)
	assert.Equal(t, []string{"display_name"}, mask, "隐式掩码只取已设置的字段")

	mask, err = aip.ResolveMask(&fieldmaskpb.FieldMask{Paths: []string{"*"}}, msg, userUpdatableFields...)
	require.NoError(t, err)
	in, err := userUpdateFromProto(msg, mask)
	require.NoError(t, err)
	require.NotNil(t, in.DepartmentID)
	assert.Equal(t, uuid.Nil, *in.DepartmentID, "全量替换时空部门表示移出部门")
	assert.Equal(t, "", *in.Email)
	assert.Equal(t, "", *in.Phone)
	assert.Equal(t, "x", *in.DisplayName)

	_, err = userUpdateFromProto(&iamv1.User{Name: "bad"}, mask)
	require.ErrorIs(t, err, biz.ErrUserNotFound)
	_, err = userUpdateFromProto(&iamv1.User{Name: msg.GetName(), Department: "departments/x"}, []string{"department"})
	require.ErrorIs(t, err, biz.ErrDepartmentNotFound)
}

// TestUserSingleFieldPatchValidates 断言每个可更新字段单独 PATCH 都能通过 protovalidate（设计第 9.1 节）。
func TestUserSingleFieldPatchValidates(t *testing.T) {
	t.Parallel()
	v, err := protovalidate.New()
	require.NoError(t, err)
	name := "users/" + userTestID.String()
	cases := map[string]*iamv1.User{
		"display_name": {Name: name, DisplayName: "新名字"},
		"email":        {Name: name, Email: "a@example.com"},
		"phone":        {Name: name, Phone: "+8613800001234"},
		"department":   {Name: name, Department: "departments/" + userTestDept.String()},
	}
	for field, u := range cases {
		req := &iamv1.UpdateUserRequest{User: u, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{field}}}
		require.NoError(t, v.Validate(req), field)
	}
	// 清除字段（零值）同样通过校验。
	for _, field := range userUpdatableFields {
		req := &iamv1.UpdateUserRequest{User: &iamv1.User{Name: name}, UpdateMask: &fieldmaskpb.FieldMask{
			Paths: []string{field},
		}}
		require.NoError(t, v.Validate(req), field)
	}
	// 其他请求的最小形式。
	for _, m := range []proto.Message{
		&iamv1.CreateUserRequest{User: &iamv1.User{Username: "zhang"}},
		&iamv1.AssignUserRolesRequest{Name: name},
		&iamv1.DisableUserRequest{Name: name},
		&iamv1.ListUsersRequest{},
	} {
		require.NoError(t, v.Validate(m))
	}
	require.Error(t, v.Validate(&iamv1.UpdateUserRequest{User: &iamv1.User{Name: name, Email: "bad"}}))
}

func TestParseUserFilter(t *testing.T) {
	t.Parallel()
	conds, err := parseUserFilter(`department = "departments/` + userTestDept.String() + `" username = "Zhang*" ` +
		`state = STATE_ACTIVE display_name = "张*"`)
	require.NoError(t, err)
	assert.Equal(t, []listing.FilterCondition{
		{Field: "department", Op: listing.OpEq, Value: userTestDept.String()},
		{Field: "username", Op: listing.OpEq, Value: "zhang", Prefix: true},
		{Field: "state", Op: listing.OpEq, Value: "STATE_ACTIVE"},
		{Field: "display_name", Op: listing.OpEq, Value: "张", Prefix: true},
	}, conds)
	for _, bad := range []string{
		`department = "` + userTestDept.String() + `"`, `department = "departments/x"`, `email = "a"`,
		`state = A*`, `create_time > "2026"`,
	} {
		_, err := parseUserFilter(bad)
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), bad)
	}
}

// TestParseUserFilterMultibyte：未加引号的多字节值不被截断（Å 的后续字节 0x85、à 的 0xA0 不是分隔符）。
func TestParseUserFilterMultibyte(t *testing.T) {
	t.Parallel()
	conds, err := parseUserFilter(`display_name = Åà* AND username = Åà`)
	require.NoError(t, err)
	assert.Equal(t, []listing.FilterCondition{
		{Field: "display_name", Op: listing.OpEq, Value: "Åà", Prefix: true},
		{Field: "username", Op: listing.OpEq, Value: "åà"},
	}, conds)
}
