package service

import (
	"context"
	"strings"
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

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/biz/mock"
)

var (
	dsvcTenant = uuid.MustParse("0190f3c2-7a4b-7c3d-8e5f-0000000000aa")
	dsvcNow    = time.Date(2026, 11, 22, 8, 0, 0, 0, time.UTC)
)

type dsvcClock struct{}

func (dsvcClock) Now() time.Time { return dsvcNow }

type dsvcIDs struct{ id uuid.UUID }

func (g dsvcIDs) New() uuid.UUID { return g.id }

type dsvcAuditor struct{ entries []biz.AuditEntry }

func (a *dsvcAuditor) Record(_ context.Context, entries ...biz.AuditEntry) error {
	a.entries = append(a.entries, entries...)
	return nil
}

type dsvcEvents struct{}

func (dsvcEvents) Publish(context.Context, ...biz.Event) error { return nil }

// dsvcNode 构造 parent 之下的部门（parent 为 nil 表示根部门）。
func dsvcNode(parent *biz.Department) *biz.Department {
	id := uuid.Must(uuid.NewV7())
	d := &biz.Department{
		ID: id, TenantID: dsvcTenant, Kind: biz.DepartmentKindDepartment, DisplayName: "d-" + id.String()[30:],
		Depth: 1, Revision: 3, CreatedAt: dsvcNow, UpdatedAt: dsvcNow.Add(time.Minute), CreatedBy: "user:x",
	}
	parentPath := ""
	if parent != nil {
		d.ParentID, d.Depth, parentPath = parent.ID, parent.Depth+1, parent.Path
	}
	d.Path = biz.ChildDepartmentPath(parentPath, id)
	return d
}

// dsvcEnv 是 DepartmentService 的测试环境：真实用例 + mock 仓储，调用方为平台管理员（ALL）。
type dsvcEnv struct {
	repo    *mock.MockDepartmentRepo
	vrepo   *mock.MockVersionRepo
	auditor *dsvcAuditor
	newID   uuid.UUID
	svc     *DepartmentService
	ctx     context.Context
}

func newDsvcEnv(t *testing.T) *dsvcEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	e := &dsvcEnv{
		repo: mock.NewMockDepartmentRepo(ctrl), vrepo: mock.NewMockVersionRepo(ctrl), auditor: &dsvcAuditor{},
		newID: uuid.Must(uuid.NewV7()),
	}
	uc := biz.NewDepartmentUsecase(biz.DepartmentDeps{
		Tx: snapshotTx{}, Callers: biz.NewCallerResolver(snapshotTx{}, mock.NewMockRoleRepo(ctrl), e.repo),
		Departments: e.repo, Users: mock.NewMockUserRepo(ctrl), VersionRepo: e.vrepo,
		Versions: biz.NewVersions(e.vrepo, nil, nil, dsvcEvents{}, nil), Events: dsvcEvents{}, Auditor: e.auditor,
		Clock: dsvcClock{}, IDs: dsvcIDs{id: e.newID},
	})
	pager, err := pagination.NewPager("0123456789abcdef0123456789abcdef", "")
	require.NoError(t, err)
	e.svc = NewDepartmentService(uc, pager)
	e.ctx = principal.WithPrincipal(t.Context(), &principal.Principal{
		Type: principal.TypeUser, ID: uuid.NewString(), TenantID: dsvcTenant.String(), PlatformAdmin: true,
	})
	e.vrepo.EXPECT().AdvanceEpochs(gomock.Any(), gomock.Any(), biz.EpochGrant, gomock.Any()).
		DoAndReturn(epochAdvanced).AnyTimes()
	return e
}

func TestDeptToProto(t *testing.T) {
	t.Parallel()
	root := dsvcNode(nil)
	mid := dsvcNode(root)
	leaf := dsvcNode(mid)
	leaf.LeaderUserID = uuid.Must(uuid.NewV7())
	got, err := deptToProto(leaf)
	require.NoError(t, err)
	assert.Equal(t, "departments/"+leaf.ID.String(), got.GetName())
	assert.Equal(t, "departments/"+mid.ID.String(), got.GetParent())
	assert.Equal(t, "users/"+leaf.LeaderUserID.String(), got.GetLeader())
	assert.Equal(t, []string{"departments/" + root.ID.String(), "departments/" + mid.ID.String()}, got.GetAncestors())
	assert.Equal(t, int32(3), got.GetDepth())
	assert.Equal(t, iamv1.Department_KIND_DEPARTMENT, got.GetKind())
	assert.Equal(t, `"3"`, got.GetEtag())
	assert.Equal(t, dsvcNow, got.GetCreateTime().AsTime())
	assert.Equal(t, dsvcNow.Add(time.Minute), got.GetUpdateTime().AsTime())

	r, err := deptToProto(root)
	require.NoError(t, err)
	assert.Empty(t, r.GetParent())
	assert.Empty(t, r.GetLeader())
	assert.Empty(t, r.GetAncestors())

	// 物化路径非法时转换失败，不输出残缺的 ancestors。
	for _, bad := range []string{"", "/abc/", "/" + strings.Repeat("A", 32) + "/", root.Path + "zz/"} {
		broken := leaf.Clone()
		broken.Path = bad
		_, err := deptToProto(broken)
		require.Error(t, err, bad)
		_, err = deptToProtos([]*biz.Department{root, broken})
		require.Error(t, err, bad)
	}

	assert.Equal(t, biz.DepartmentKindCustomer, deptKindFromProto(iamv1.Department_KIND_CUSTOMER))
	assert.Equal(t, biz.DepartmentKind(""), deptKindFromProto(iamv1.Department_KIND_UNSPECIFIED))
	assert.Equal(t, iamv1.Department_KIND_CUSTOMER, deptKindToProto(biz.DepartmentKindCustomer))
	assert.Equal(t, iamv1.Department_KIND_UNSPECIFIED, deptKindToProto("x"))

	for _, bad := range []string{
		"", "users/" + root.ID.String(), "departments/nope",
		"departments/" + uuid.New().String()[:8], "departments/" + "0190F3C2-7A4B-7C3D-8E5F-0123456789AB",
	} {
		_, err := deptIDFromName(bad)
		require.ErrorIs(t, err, biz.ErrDepartmentNotFound, bad)
	}
	id, err := deptParentFromName("")
	require.NoError(t, err)
	assert.Equal(t, uuid.Nil, id)
	for _, bad := range []string{"departments/" + root.ID.String(), "users/x"} {
		_, err := deptLeaderFromName(bad)
		require.ErrorIs(t, err, biz.ErrUserNotFound, bad)
	}
}

func TestDeptAuditValues(t *testing.T) {
	t.Parallel()
	c := aip.NewCodec("审计值")
	RegisterDepartmentAuditValues(c)
	root := dsvcNode(nil)
	child := dsvcNode(root)
	child.LeaderUserID = uuid.Must(uuid.NewV7())

	m, err := c.Encode(child)
	require.NoError(t, err)
	want, err := deptToProto(child)
	require.NoError(t, err)
	assert.True(t, proto.Equal(want, m))

	broken := child.Clone()
	broken.Path = "/bad/"
	assert.Panics(t, func() { _, _ = c.Encode(broken) }, "路径非法时不得生成缺少字段的审计值")

	roleID := uuid.Must(uuid.NewV7())
	before, err := c.Encode(&biz.RoleCustomDepartments{
		ID: roleID, Code: "ops", DepartmentIDs: []uuid.UUID{root.ID, child.ID}, Revision: 4,
	})
	require.NoError(t, err)
	after, err := c.Encode(&biz.RoleCustomDepartments{
		ID: roleID, Code: "ops", DepartmentIDs: []uuid.UUID{root.ID}, Revision: 5,
	})
	require.NoError(t, err)
	assert.True(t, proto.Equal(&iamv1.Role{
		Name: "roles/" + roleID.String(), Code: "ops", Etag: `"5"`,
		CustomDepartments: []string{"departments/" + root.ID.String()},
	}, after))
	assert.Equal(t, []string{"custom_departments", "etag"}, audit.ChangedFields(before, after))
	empty, err := c.Encode(&biz.RoleCustomDepartments{ID: roleID, Code: "ops", Revision: 6})
	require.NoError(t, err)
	assert.Empty(t, empty.(*iamv1.Role).GetCustomDepartments())
}

func TestDeptFilter(t *testing.T) {
	t.Parallel()
	pid := uuid.New()
	got, err := deptFilter(`parent = "departments/` + pid.String() + `" kind = KIND_DEPARTMENT display_name = "研*"`)
	require.NoError(t, err)
	assert.Equal(t, []listing.FilterCondition{
		{Field: "parent", Op: listing.OpEq, Value: pid.String()},
		{Field: "kind", Op: listing.OpEq, Value: "department"},
		{Field: "display_name", Op: listing.OpEq, Value: "研", Prefix: true},
	}, got)
	got, err = deptFilter(`parent = "" AND kind != KIND_CUSTOMER`)
	require.NoError(t, err)
	assert.Equal(t, []listing.FilterCondition{
		{Field: "parent", Op: listing.OpEq, Value: ""}, {Field: "kind", Op: listing.OpNe, Value: "customer"},
	}, got)
	for _, bad := range []string{
		"parent = x", `parent = "users/` + pid.String() + `"`, "kind = department", "kind = KIND_UNSPECIFIED",
		"depth = 1", "parent > 1", "kind = K*",
	} {
		_, err := deptFilter(bad)
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), bad)
	}
	assert.NotEqual(t, deptFilterHashParts([]listing.FilterCondition{{Field: "kind", Op: listing.OpEq, Value: "a"}}),
		deptFilterHashParts([]listing.FilterCondition{{Field: "kind", Op: listing.OpNe, Value: "a"}}))
}

// TestDeptUpdateRequestsValidate 覆盖「只带单个字段的 PATCH 通过 protovalidate」（设计第 9.1 节）。
func TestDeptUpdateRequestsValidate(t *testing.T) {
	t.Parallel()
	v, err := protovalidate.New()
	require.NoError(t, err)
	name := "departments/" + uuid.NewString()
	for _, tc := range []struct {
		field string
		dept  *iamv1.Department
	}{
		{"display_name", &iamv1.Department{Name: name, DisplayName: "新名"}},
		{"sort_order", &iamv1.Department{Name: name, SortOrder: 3}},
		{"leader", &iamv1.Department{Name: name, Leader: "users/" + uuid.NewString()}},
		{"leader", &iamv1.Department{Name: name}},
	} {
		req := &iamv1.UpdateDepartmentRequest{Department: tc.dept, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{tc.field}}}
		require.NoError(t, v.Validate(req), tc.field)
		mask, err := aip.ResolveMask(req.GetUpdateMask(), req.GetDepartment(), deptUpdatable...)
		require.NoError(t, err)
		assert.Equal(t, []string{tc.field}, mask)
	}
	require.NoError(t, v.Validate(&iamv1.CreateDepartmentRequest{Department: &iamv1.Department{DisplayName: "x"}}))
	require.NoError(t, v.Validate(&iamv1.MoveDepartmentRequest{Name: name}), "parent 为空表示移为根部门")
}

func TestDeptPatchMask(t *testing.T) {
	t.Parallel()
	leader := uuid.New()
	in := &iamv1.Department{DisplayName: "n", SortOrder: 2, Leader: "users/" + leader.String()}
	p, err := deptPatch(in, []string{"display_name", "leader", "sort_order"})
	require.NoError(t, err)
	assert.Equal(t, biz.DepartmentPatch{DisplayName: dsvcStr("n"), SortOrder: dsvcI32(2), LeaderUserID: &leader}, p)

	p, err = deptPatch(&iamv1.Department{}, []string{"leader"})
	require.NoError(t, err)
	assert.Equal(t, uuid.Nil, *p.LeaderUserID, "掩码含 leader 而值为空表示清空")
	_, err = deptPatch(&iamv1.Department{Leader: "users/bad"}, []string{"leader"})
	require.ErrorIs(t, err, biz.ErrUserNotFound)

	for _, bad := range []string{"parent", "kind", "name", "etag", "depth"} {
		_, err := aip.ResolveMask(&fieldmaskpb.FieldMask{Paths: []string{bad}}, in, deptUpdatable...)
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), bad)
	}
	all, err := aip.ResolveMask(&fieldmaskpb.FieldMask{Paths: []string{"*"}}, in, deptUpdatable...)
	require.NoError(t, err)
	assert.Equal(t, []string{"display_name", "leader", "sort_order"}, all)
}

func dsvcStr(s string) *string { return &s }
func dsvcI32(v int32) *int32   { return &v }

func TestDepartmentServiceRPCs(t *testing.T) {
	t.Parallel()
	e := newDsvcEnv(t)
	root := dsvcNode(nil)
	child := dsvcNode(root)

	// Get
	e.repo.EXPECT().GetDepartment(gomock.Any(), dsvcTenant, child.ID, biz.LockNone).Return(child, nil)
	got, err := e.svc.GetDepartment(e.ctx, &iamv1.GetDepartmentRequest{Name: "departments/" + child.ID.String()})
	require.NoError(t, err)
	assert.Equal(t, "departments/"+child.ID.String(), got.GetName())
	_, err = e.svc.GetDepartment(e.ctx, &iamv1.GetDepartmentRequest{Name: "departments/x"})
	require.ErrorIs(t, err, biz.ErrDepartmentNotFound)
	e.repo.EXPECT().GetDepartment(gomock.Any(), dsvcTenant, root.ID, biz.LockNone).Return(nil, biz.ErrDepartmentNotFound)
	_, err = e.svc.GetDepartment(e.ctx, &iamv1.GetDepartmentRequest{Name: "departments/" + root.ID.String()})
	require.ErrorIs(t, err, biz.ErrDepartmentNotFound)
	broken := child.Clone()
	broken.Path = "/bad/"
	e.repo.EXPECT().GetDepartment(gomock.Any(), dsvcTenant, child.ID, biz.LockNone).Return(broken, nil)
	_, err = e.svc.GetDepartment(e.ctx, &iamv1.GetDepartmentRequest{Name: "departments/" + child.ID.String()})
	require.ErrorContains(t, err, `部门路径 "/bad/"`)

	// List：两页，第二页沿用令牌。
	filter := []listing.FilterCondition{{Field: "parent", Op: listing.OpEq, Value: ""}}
	all := biz.OrgScope{All: true}
	e.repo.EXPECT().ListDepartments(gomock.Any(), dsvcTenant,
		listing.Query{Filter: filter, Page: listing.Page{Offset: 0, Limit: 2}}, all).Return([]*biz.Department{root, child}, nil)
	e.repo.EXPECT().CountDepartments(gomock.Any(), dsvcTenant, filter, all).Return(int64(2), nil)
	resp, err := e.svc.ListDepartments(e.ctx, &iamv1.ListDepartmentsRequest{PageSize: 1, Filter: `parent = ""`})
	require.NoError(t, err)
	require.Len(t, resp.GetDepartments(), 1)
	assert.Equal(t, int32(2), resp.GetTotalSize())
	require.NotEmpty(t, resp.GetNextPageToken())
	e.repo.EXPECT().ListDepartments(gomock.Any(), dsvcTenant,
		listing.Query{Filter: filter, Page: listing.Page{Offset: 1, Limit: 2}}, all).Return([]*biz.Department{child}, nil)
	e.repo.EXPECT().CountDepartments(gomock.Any(), dsvcTenant, filter, all).Return(int64(2), nil)
	resp, err = e.svc.ListDepartments(e.ctx, &iamv1.ListDepartmentsRequest{
		PageSize: 1, Filter: `parent = ""`, PageToken: resp.GetNextPageToken(),
	})
	require.NoError(t, err)
	assert.Len(t, resp.GetDepartments(), 1)
	assert.Empty(t, resp.GetNextPageToken())
	_, err = e.svc.ListDepartments(e.ctx, &iamv1.ListDepartmentsRequest{PageToken: "garbage"})
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	_, err = e.svc.ListDepartments(e.ctx, &iamv1.ListDepartmentsRequest{Filter: "depth = 1"})
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	_, err = e.svc.ListDepartments(t.Context(), &iamv1.ListDepartmentsRequest{})
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
	e.repo.EXPECT().ListDepartments(gomock.Any(), dsvcTenant, gomock.Any(), all).Return(nil, errorx.Internal("X", "x"))
	_, err = e.svc.ListDepartments(e.ctx, &iamv1.ListDepartmentsRequest{})
	assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err))
	e.repo.EXPECT().ListDepartments(gomock.Any(), dsvcTenant, gomock.Any(), all).Return([]*biz.Department{broken}, nil)
	e.repo.EXPECT().CountDepartments(gomock.Any(), dsvcTenant, gomock.Any(), all).Return(int64(1), nil)
	_, err = e.svc.ListDepartments(e.ctx, &iamv1.ListDepartmentsRequest{})
	require.ErrorContains(t, err, `部门路径 "/bad/"`)

	// Create
	e.vrepo.EXPECT().LockTenantSetting(gomock.Any(), dsvcTenant).Return(&biz.TenantSetting{TenantID: dsvcTenant}, nil).
		Times(3)
	e.repo.EXPECT().GetDepartment(gomock.Any(), dsvcTenant, root.ID, biz.LockKeyShare).Return(root, nil)
	e.repo.EXPECT().CountTenantDepartments(gomock.Any(), dsvcTenant).Return(1, nil)
	e.repo.EXPECT().InsertDepartment(gomock.Any(), gomock.Any()).Return(nil)
	e.vrepo.EXPECT().BumpOrgTreeVersion(gomock.Any(), dsvcTenant).Return(&biz.TenantSetting{TenantID: dsvcTenant}, nil).
		Times(3)
	created, err := e.svc.CreateDepartment(e.ctx, &iamv1.CreateDepartmentRequest{Department: &iamv1.Department{
		Name: "departments/ignored", Parent: "departments/" + root.ID.String(), DisplayName: "研发", SortOrder: 2,
		Ancestors: []string{"ignored"}, Etag: "ignored",
	}, RequestId: uuid.NewString()})
	require.NoError(t, err)
	assert.Equal(t, "departments/"+e.newID.String(), created.GetName())
	assert.Equal(t, []string{"departments/" + root.ID.String()}, created.GetAncestors())
	assert.Equal(t, int32(2), created.GetDepth())
	assert.Equal(t, `"1"`, created.GetEtag())
	_, err = e.svc.CreateDepartment(e.ctx, &iamv1.CreateDepartmentRequest{Department: &iamv1.Department{
		Parent: "departments/x", DisplayName: "x",
	}})
	require.ErrorIs(t, err, biz.ErrDepartmentNotFound)
	_, err = e.svc.CreateDepartment(e.ctx, &iamv1.CreateDepartmentRequest{Department: &iamv1.Department{
		Leader: "users/x", DisplayName: "x",
	}})
	require.ErrorIs(t, err, biz.ErrUserNotFound)
	_, err = e.svc.CreateDepartment(e.ctx, &iamv1.CreateDepartmentRequest{Department: &iamv1.Department{}})
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), "Create 必填由 biz 判定")

	// Update：etag 取自 metadata if-match。
	renamed := child.Clone()
	renamed.DisplayName, renamed.Revision = "新名", 4
	e.repo.EXPECT().GetDepartment(gomock.Any(), dsvcTenant, child.ID, biz.LockUpdate).Return(child, nil)
	e.repo.EXPECT().UpdateDepartment(gomock.Any(), dsvcTenant, child.ID, biz.DepartmentPatch{DisplayName: dsvcStr("新名")}).
		Return(renamed, nil)
	ctx := metadata.NewIncomingContext(e.ctx, metadata.Pairs("if-match", `"3"`))
	upd, err := e.svc.UpdateDepartment(ctx, &iamv1.UpdateDepartmentRequest{
		Department: &iamv1.Department{Name: "departments/" + child.ID.String(), DisplayName: "新名"},
	})
	require.NoError(t, err)
	assert.Equal(t, `"4"`, upd.GetEtag())
	for _, req := range []*iamv1.UpdateDepartmentRequest{
		{Department: &iamv1.Department{Name: "bad"}},
		{
			Department: &iamv1.Department{Name: "departments/" + child.ID.String()},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"parent"}},
		},
		{Department: &iamv1.Department{Name: "departments/" + child.ID.String(), Etag: "x"}},
		{
			Department: &iamv1.Department{Name: "departments/" + child.ID.String(), Leader: "users/x"},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"leader"}},
		},
	} {
		_, err := e.svc.UpdateDepartment(e.ctx, req)
		require.Error(t, err)
	}
	e.repo.EXPECT().GetDepartment(gomock.Any(), dsvcTenant, child.ID, biz.LockUpdate).Return(child, nil)
	_, err = e.svc.UpdateDepartment(e.ctx, &iamv1.UpdateDepartmentRequest{
		Department: &iamv1.Department{Name: "departments/" + child.ID.String(), Etag: `"2"`, SortOrder: 5},
	})
	assert.Equal(t, errorx.ReasonConflict, errorx.ReasonOf(err))

	// Move
	other := dsvcNode(nil)
	moved := child.Clone()
	moved.ParentID, moved.Path = other.ID, biz.ChildDepartmentPath(other.Path, child.ID)
	e.repo.EXPECT().GetDepartment(gomock.Any(), dsvcTenant, child.ID, biz.LockUpdate).Return(child, nil)
	e.repo.EXPECT().GetDepartment(gomock.Any(), dsvcTenant, other.ID, biz.LockKeyShare).Return(other, nil)
	e.repo.EXPECT().SubtreeMaxDepth(gomock.Any(), dsvcTenant, child.Path).Return(2, nil)
	e.repo.EXPECT().MoveDepartment(gomock.Any(), dsvcTenant, child.ID, other.ID, child.Path, moved.Path, 0).
		Return(moved, nil)
	mv, err := e.svc.MoveDepartment(e.ctx, &iamv1.MoveDepartmentRequest{
		Name: "departments/" + child.ID.String(), Parent: "departments/" + other.ID.String(), Etag: `"3"`,
	})
	require.NoError(t, err)
	assert.Equal(t, "departments/"+other.ID.String(), mv.GetParent())
	for _, req := range []*iamv1.MoveDepartmentRequest{
		{Name: "bad"},
		{Name: "departments/" + child.ID.String(), Parent: "departments/bad"},
		{Name: "departments/" + child.ID.String(), Etag: "bad"},
	} {
		_, err := e.svc.MoveDepartment(e.ctx, req)
		require.Error(t, err)
	}

	// Delete
	e.repo.EXPECT().GetDepartment(gomock.Any(), dsvcTenant, child.ID, biz.LockUpdate).Return(child, nil)
	e.repo.EXPECT().HasChildren(gomock.Any(), dsvcTenant, child.ID).Return(false, nil)
	e.repo.EXPECT().HasMembers(gomock.Any(), dsvcTenant, child.ID).Return(false, nil)
	e.repo.EXPECT().DeleteRoleDepartmentRefs(gomock.Any(), dsvcTenant, child.ID).Return(nil, nil)
	e.repo.EXPECT().DeleteDepartment(gomock.Any(), dsvcTenant, child.ID).Return(nil)
	_, err = e.svc.DeleteDepartment(e.ctx, &iamv1.DeleteDepartmentRequest{
		Name: "departments/" + child.ID.String(), Etag: `"3"`,
	})
	require.NoError(t, err)
	_, err = e.svc.DeleteDepartment(e.ctx, &iamv1.DeleteDepartmentRequest{Name: "bad"})
	require.ErrorIs(t, err, biz.ErrDepartmentNotFound)
	_, err = e.svc.DeleteDepartment(e.ctx, &iamv1.DeleteDepartmentRequest{Name: "departments/" + child.ID.String(), Etag: "x"})
	assert.Equal(t, errorx.ReasonConflict, errorx.ReasonOf(err))
	_, err = e.svc.DeleteDepartment(t.Context(), &iamv1.DeleteDepartmentRequest{Name: "departments/" + child.ID.String()})
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))

	actions := make([]string, len(e.auditor.entries))
	for i, a := range e.auditor.entries {
		actions[i] = a.Action
	}
	assert.Equal(t, []string{"advanced", "created", "updated", "advanced", "moved", "advanced", "deleted"}, actions,
		"每个成功的写方法一条业务审计，组织树变化另附代次审计")
}
