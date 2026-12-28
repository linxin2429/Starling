//go:build integration

package server

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/db"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/conf"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

type grantITEnv struct {
	*appITEnv
	rpc     iamv1.InternalServiceClient
	signers map[string]signer
}

func newGrantITEnv(t *testing.T) *grantITEnv {
	t.Helper()
	signers := map[string]signer{}
	e := startServerWith(t, func(cfg *conf.Config) {
		for _, name := range []string{"rule", "alarm", "notify", "command"} {
			s := newSigner(t, name, []string{"service"}, authn.AudienceInternalIAM)
			cfg.PrincipalToken.Keys[s.key.ID] = s.kcfg
			signers[name] = s
		}
	})
	signers["data"], signers["device"], signers["rogue"], signers["apigw"] = e.data, e.device, e.rogue, e.apigw
	return &grantITEnv{appITEnv: newAppITEnv(t, e, "standard"), rpc: iamv1.NewInternalServiceClient(e.conn), signers: signers}
}

func (x *grantITEnv) service(t *testing.T, name string) context.Context {
	t.Helper()
	return withToken(x.signers[name].token(t, &principal.Principal{Type: principal.TypeService, ID: name}))
}

func (x *grantITEnv) review(t *testing.T, caller string, checks ...*iamv1.GrantCheck) *iamv1.BatchCheckGrantsResponse {
	t.Helper()
	got, err := x.rpc.BatchCheckGrants(x.service(t, caller), &iamv1.BatchCheckGrantsRequest{
		TenantId: x.tenant.String(), Checks: checks,
	})
	require.NoError(t, err)
	require.Equal(t, x.tenant.String(), got.GetTenantId())
	require.Len(t, got.GetResults(), len(checks))
	require.Positive(t, got.GetTenantEpoch())
	require.Positive(t, got.GetGrantEpoch())
	require.Positive(t, got.GetTenantRevision())
	require.Positive(t, got.GetPv())
	require.Positive(t, got.GetOrgTreeVersion())
	require.NoError(t, got.GetCheckTime().CheckValid())
	for i, c := range checks {
		assert.Equal(t, c.GetCheckId(), got.GetResults()[i].GetCheckId())
		assert.Equal(t, c.GetPurpose(), got.GetResults()[i].GetPurpose())
	}
	return got
}

func grantITUser(t *testing.T, id uint32, name string, permissions ...string) *iamv1.GrantCheck {
	t.Helper()
	return &iamv1.GrantCheck{
		CheckId: id, PrincipalType: commonv1.PrincipalType_PRINCIPAL_TYPE_USER,
		AuthorizerId: t2ID(t, name).String(), Purpose: iamv1.GrantPurpose_GRANT_PURPOSE_PERMISSIONS,
		RequiredPermissions: permissions,
	}
}

func grantITEpochs(r *iamv1.BatchCheckGrantsResponse) *iamv1.GrantEpochs {
	return &iamv1.GrantEpochs{
		TenantEpoch: r.GetTenantEpoch(), GrantEpoch: r.GetGrantEpoch(),
		PrincipalEpoch: r.GetResults()[0].GetPrincipalEpoch(),
	}
}

func TestGrantReviewService(t *testing.T) {
	x := newGrantITEnv(t)
	t.Run("服务与用途隔离", x.testCallers)
	t.Run("批次边界与顺序", x.testBatchBoundary)
	t.Run("用户撤销恢复不可复用", x.testUserGrant)
	t.Run("角色权限和范围的撤销恢复", x.testSharedGrant)
	t.Run("应用强复核及负责人联动", x.testAppGrant)
	t.Run("通知最少字段与重试交集", x.testRecipients)
	t.Run("跨租户主体和收件人隔离", x.testForeignIdentity)
	t.Run("收件人上限先于求交", x.testRecipientLimit)
	t.Run("租户停用恢复不可复用", x.testTenantEpoch)
}

func (x *grantITEnv) testCallers(t *testing.T) {
	t.Helper()
	self := grantITUser(t, 1, x.owner)
	self.Purpose = iamv1.GrantPurpose_GRANT_PURPOSE_SELF_ADDRESS_VERIFY
	got := x.review(t, "notify", self)
	require.True(t, got.GetResults()[0].GetAllowed())
	assert.Equal(t, iamv1.DataScope_DATA_SCOPE_SELF, got.GetResults()[0].GetScope())
	assert.Empty(t, got.GetResults()[0].GetDepartmentIds())
	for _, name := range []string{"rule", "alarm", "data", "command", "apigw", "device", "rogue"} {
		_, err := x.rpc.BatchCheckGrants(x.service(t, name), &iamv1.BatchCheckGrantsRequest{
			TenantId: x.tenant.String(),
			Checks:   []*iamv1.GrantCheck{self},
		})
		assert.Equal(t, errorx.CodePermissionDenied, roleITCode(err), name)
		_, err = x.rpc.ResolveNotificationRecipients(x.service(t, name), x.recipientQuery(t, x.owner))
		assert.Equal(t, errorx.CodePermissionDenied, roleITCode(err), name)
	}
	for _, code := range []string{"device:device:revealSecret", "iam:rolePermission:resolve", "rule:managedRule:read", "other:secret:read"} {
		_, err := x.rpc.BatchCheckGrants(x.service(t, "rule"), &iamv1.BatchCheckGrantsRequest{
			TenantId: x.tenant.String(), Checks: []*iamv1.GrantCheck{grantITUser(t, 1, x.owner, code)},
		})
		assert.Equal(t, errorx.CodePermissionDenied, roleITCode(err), code)
	}
	valid := grantITUser(t, 1, x.owner, "device:device:read")
	for _, checks := range [][]*iamv1.GrantCheck{{self, valid}, {valid, valid}, {grantITUser(t, 1, x.owner)}} {
		_, err := x.rpc.BatchCheckGrants(x.service(t, "rule"), &iamv1.BatchCheckGrantsRequest{
			TenantId: x.tenant.String(), Checks: checks,
		})
		assert.Equal(t, errorx.CodeInvalidArgument, roleITCode(err))
	}
}

func (x *grantITEnv) testBatchBoundary(t *testing.T) {
	t.Helper()
	user := x.user(t, "grant-batch", x.d1)
	_, err := x.users.AssignUserRoles(x.padm, &iamv1.AssignUserRolesRequest{Name: user, Roles: []string{x.lowRole}})
	require.NoError(t, err)
	checks := make([]*iamv1.GrantCheck, 100)
	for i := uint32(0); i < 100; i++ {
		code := "device:device:read"
		if i%2 == 1 {
			code = "rule:rule:publish"
		}
		checks[i] = grantITUser(t, 100-i, user, code)
	}
	r := x.review(t, "rule", checks...)
	for i, result := range r.GetResults() {
		assert.Equal(t, i%2 == 0, result.GetAllowed())
	}
	_, err = x.rpc.BatchCheckGrants(x.service(t, "rule"), &iamv1.BatchCheckGrantsRequest{
		TenantId: x.tenant.String(), Checks: append(checks, grantITUser(t, 101, user, "device:device:read")),
	})
	require.Equal(t, errorx.CodeInvalidArgument, roleITCode(err))
}

func (x *grantITEnv) testUserGrant(t *testing.T) {
	t.Helper()
	user := x.user(t, "grant-editor", x.d1)
	assign := func(roles ...string) {
		_, err := x.users.AssignUserRoles(x.padm, &iamv1.AssignUserRolesRequest{Name: user, Roles: roles})
		require.NoError(t, err)
	}
	assign(x.lowRole)
	permitted := grantITUser(t, 6, user, "device:device:read")
	refused := grantITUser(t, 2, user, "rule:rule:publish")
	unknown := grantITUser(t, 4, "users/"+uuid.NewString(), "device:device:read")
	r := x.review(t, "rule", permitted, refused, unknown)
	require.True(t, r.GetEnabled())
	require.True(t, r.GetResults()[0].GetAllowed())
	assert.Equal(t, iamv1.DataScope_DATA_SCOPE_ALL, r.GetResults()[0].GetScope())
	assert.Positive(t, r.GetResults()[0].GetUv())
	for _, item := range r.GetResults()[1:] {
		require.False(t, item.GetAllowed())
		assert.Equal(t, iamv1.DataScope_DATA_SCOPE_UNSPECIFIED, item.GetScope())
		assert.Empty(t, item.GetDepartmentIds())
	}
	for _, name := range []string{"data", "alarm", "command"} {
		assert.True(t, x.review(t, name, permitted).GetResults()[0].GetAllowed(), name)
	}
	permitted.ExpectedEpochs = grantITEpochs(r)
	require.True(t, x.review(t, "rule", permitted).GetResults()[0].GetAllowed())
	assign()
	assign(x.lowRole)
	require.False(t, x.review(t, "rule", permitted).GetResults()[0].GetAllowed())
	permitted.ExpectedEpochs = nil
	next := x.review(t, "rule", permitted)
	require.True(t, next.GetResults()[0].GetAllowed())
	assert.Equal(t, r.GetGrantEpoch(), next.GetGrantEpoch())
	assert.Equal(t, r.GetResults()[0].GetPrincipalEpoch()+1, next.GetResults()[0].GetPrincipalEpoch())
	permitted.ExpectedEpochs = grantITEpochs(next)
	x.dept(t, "新部门", x.d2)
	deptChange := x.review(t, "rule", permitted)
	assert.False(t, deptChange.GetResults()[0].GetAllowed())
	assert.Equal(t, next.GetGrantEpoch()+1, deptChange.GetGrantEpoch())
	rows := x.audits(t, "audit.iam.grant_epoch.advanced", user)
	require.Len(t, rows, 1)
	assert.Equal(t, "1", rows[0].GetOldValue().AsMap()["value"])
	assert.Equal(t, "2", rows[0].GetNewValue().AsMap()["value"])
	assert.Equal(t, "user_roles_changed", rows[0].GetNewValue().AsMap()["reason"])
}

func (x *grantITEnv) testSharedGrant(t *testing.T) {
	t.Helper()
	role := "roles/" + x.fx.role(t, "grant_control", "device:device:read", "device:deviceGroup:read").String()
	user := x.user(t, "role-editor", x.d1)
	_, err := x.users.AssignUserRoles(x.padm, &iamv1.AssignUserRolesRequest{Name: user, Roles: []string{role}})
	require.NoError(t, err)
	c := iamv1.NewRoleServiceClient(x.e.conn)
	check := grantITUser(t, 1, user, "device:device:read")
	review := func() *iamv1.BatchCheckGrantsResponse { return x.review(t, "rule", check) }
	initial := review()
	require.True(t, initial.GetResults()[0].GetAllowed())
	check.ExpectedEpochs = grantITEpochs(initial)
	for _, permissions := range [][]string{{"device:deviceGroup:read"}, {"device:device:read", "device:deviceGroup:read"}} {
		_, err = c.UpdateRole(x.padm, &iamv1.UpdateRoleRequest{
			Role:       &iamv1.Role{Name: role, Permissions: permissions},
			UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"permissions"}},
		})
		require.NoError(t, err)
	}
	require.False(t, review().GetResults()[0].GetAllowed(), "撤权又归还不恢复原代")
	check.ExpectedEpochs = nil
	restored := review()
	require.True(t, restored.GetResults()[0].GetAllowed())
	assert.Equal(t, initial.GetGrantEpoch()+1, restored.GetGrantEpoch())
	check.ExpectedEpochs = grantITEpochs(restored)
	_, err = c.UpdateRole(x.padm, &iamv1.UpdateRoleRequest{
		Role:       &iamv1.Role{Name: role, DataScope: iamv1.DataScope_DATA_SCOPE_DEPARTMENT_AND_BELOW},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"data_scope"}},
	})
	require.NoError(t, err)
	assert.False(t, review().GetResults()[0].GetAllowed())
	check.ExpectedEpochs = nil
	narrow := review()
	require.True(t, narrow.GetResults()[0].GetAllowed())
	assert.Equal(t, restored.GetGrantEpoch()+1, narrow.GetGrantEpoch())
	assert.Equal(t, iamv1.DataScope_DATA_SCOPE_DEPARTMENT_AND_BELOW, narrow.GetResults()[0].GetScope())
	assert.Equal(t, []string{t2ID(t, x.d1).String()}, narrow.GetResults()[0].GetDepartmentIds())
	check.ExpectedEpochs = grantITEpochs(narrow)
	_, err = x.users.DisableUser(x.padm, &iamv1.DisableUserRequest{Name: user})
	require.NoError(t, err)
	_, err = x.users.EnableUser(x.padm, &iamv1.EnableUserRequest{Name: user})
	require.NoError(t, err)
	assert.False(t, review().GetResults()[0].GetAllowed())
	check.ExpectedEpochs = nil
	again := review()
	require.True(t, again.GetResults()[0].GetAllowed())
	assert.Equal(t, narrow.GetResults()[0].GetPrincipalEpoch()+1, again.GetResults()[0].GetPrincipalEpoch())
}

func (x *grantITEnv) testAppGrant(t *testing.T) {
	t.Helper()
	app := x.createApp(t, "授权应用", x.owner, x.lowRole)
	key := x.issueKey(t, app.GetName())
	resolved, err := x.rpc.ResolveAccessKey(x.service(t, "apigw"), &iamv1.ResolveAccessKeyRequest{AccessKeyId: key.GetAccessKeyId()})
	require.NoError(t, err)
	require.Equal(t, appITKeyID(t, key.GetName()).String(), resolved.GetAccessKeyRef())
	require.Positive(t, resolved.GetAppRevision())
	item := &iamv1.GrantCheck{
		CheckId: 3, PrincipalType: commonv1.PrincipalType_PRINCIPAL_TYPE_APP,
		AuthorizerId: t2ID(t, app.GetName()).String(), AccessKeyRef: resolved.GetAccessKeyRef(),
		AppRevision: resolved.GetAppRevision(), Purpose: iamv1.GrantPurpose_GRANT_PURPOSE_PERMISSIONS,
		RequiredPermissions: []string{"device:device:read"},
	}
	batch := func() *iamv1.BatchCheckGrantsResponse { return x.review(t, "rule", item) }
	first := batch()
	require.True(t, first.GetResults()[0].GetAllowed())
	item.ExpectedEpochs = grantITEpochs(first)
	require.True(t, batch().GetResults()[0].GetAllowed())
	item.AppRevision++
	assert.False(t, batch().GetResults()[0].GetAllowed())
	item.AppRevision--
	item.AccessKeyRef = uuid.NewString()
	assert.False(t, batch().GetResults()[0].GetAllowed())
	item.AccessKeyRef = resolved.GetAccessKeyRef()
	_, err = x.users.UpdateUser(x.padm, &iamv1.UpdateUserRequest{
		User:       &iamv1.User{Name: x.owner, Department: x.d2},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"department"}},
	})
	require.NoError(t, err)
	assert.False(t, batch().GetResults()[0].GetAllowed())
	item.ExpectedEpochs = nil
	second := batch()
	require.True(t, second.GetResults()[0].GetAllowed())
	assert.Equal(t, int64(2), second.GetResults()[0].GetPrincipalEpoch())
	_, err = x.apps.UpdateApp(x.padm, &iamv1.UpdateAppRequest{
		App:        &iamv1.App{Name: app.GetName(), Scopes: []string{"device:deviceGroup:read"}},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"scopes"}},
	})
	require.NoError(t, err)
	item.AppRevision++
	assert.False(t, batch().GetResults()[0].GetAllowed())
	item.RequiredPermissions = []string{"device:deviceGroup:read"}
	require.True(t, batch().GetResults()[0].GetAllowed())
	assert.Equal(t, int64(3), batch().GetResults()[0].GetPrincipalEpoch())
	_, err = x.apps.DeleteAccessKey(x.padm, &iamv1.DeleteAccessKeyRequest{Name: key.GetName()})
	require.NoError(t, err)
	assert.False(t, batch().GetResults()[0].GetAllowed())
	assert.Len(t, x.audits(t, "audit.iam.grant_epoch.advanced", app.GetName()), 3)
}

func (x *grantITEnv) recipientQuery(t *testing.T, user string) *iamv1.ResolveNotificationRecipientsRequest {
	t.Helper()
	return &iamv1.ResolveNotificationRecipientsRequest{
		TenantId:        x.tenant.String(),
		RequestedFields: iamv1.RecipientFields_RECIPIENT_FIELDS_NONE, BusinessId: uuid.NewString(),
		Selectors: []*iamv1.RecipientSelector{{Selector: &iamv1.RecipientSelector_UserId{UserId: t2ID(t, user).String()}}},
	}
}

func (x *grantITEnv) testRecipients(t *testing.T) {
	t.Helper()
	child := x.dept(t, "子部门", x.d1)
	user, err := x.users.CreateUser(x.padm, &iamv1.CreateUserRequest{User: &iamv1.User{
		Username: "recipient", Department: child, Roles: []string{x.lowRole}, Email: "testing@example.org", Phone: "+8613800001234",
	}})
	require.NoError(t, err)
	id := t2ID(t, user.GetName()).String()
	q := x.recipientQuery(t, user.GetName())
	q.Selectors = append(q.Selectors,
		&iamv1.RecipientSelector{Selector: &iamv1.RecipientSelector_RoleId{RoleId: t2ID(t, x.lowRole).String()}},
		&iamv1.RecipientSelector{
			Selector:           &iamv1.RecipientSelector_DepartmentId{DepartmentId: t2ID(t, x.d1).String()},
			IncludeDescendants: true,
		})
	resolve := func() *iamv1.ResolveNotificationRecipientsResponse {
		r, err := x.rpc.ResolveNotificationRecipients(x.service(t, "notify"), q)
		require.NoError(t, err)
		require.True(t, r.GetEnabled())
		require.Positive(t, r.GetTenantEpoch())
		return r
	}
	q.OnlyUserIds = []string{id}
	for _, fields := range []iamv1.RecipientFields{
		iamv1.RecipientFields_RECIPIENT_FIELDS_NONE,
		iamv1.RecipientFields_RECIPIENT_FIELDS_EMAIL, iamv1.RecipientFields_RECIPIENT_FIELDS_PHONE,
	} {
		q.RequestedFields = fields
		r := resolve()
		require.Len(t, r.GetRecipients(), 1)
		row := r.GetRecipients()[0]
		assert.Equal(t, id, row.GetUserId())
		assert.Positive(t, row.GetRevision())
		assert.Equal(t, []int32{0, 1, 2}, row.GetMatchedSelectorIndexes())
		assert.True(t, row.GetAvailable())
		assert.Equal(t, fields == iamv1.RecipientFields_RECIPIENT_FIELDS_EMAIL, row.GetEmail() == "testing@example.org")
		assert.Equal(t, fields == iamv1.RecipientFields_RECIPIENT_FIELDS_PHONE, row.GetPhone() == "+8613800001234")
	}
	q.OnlyUserIds = []string{uuid.NewString()}
	assert.Empty(t, resolve().GetRecipients())
	_, err = x.users.DisableUser(x.padm, &iamv1.DisableUserRequest{Name: user.GetName()})
	require.NoError(t, err)
	q.OnlyUserIds = []string{id}
	assert.Empty(t, resolve().GetRecipients())
	audits := x.audits(t, "audit.iam.notification_recipient.resolved", "tenants/"+x.tenant.String())
	require.Len(t, audits, 5)
	for _, rec := range audits {
		raw, err := protojson.Marshal(rec)
		require.NoError(t, err)
		for _, secret := range []string{"testing@example.org", "+8613800001234", id} {
			assert.NotContains(t, string(raw), secret)
		}
		assert.Contains(t, string(raw), q.GetBusinessId())
	}
}

func (x *grantITEnv) testForeignIdentity(t *testing.T) {
	t.Helper()
	other := newAppITEnv(t, x.e, "standard")
	check := grantITUser(t, 1, other.owner)
	check.Purpose = iamv1.GrantPurpose_GRANT_PURPOSE_SELF_ADDRESS_VERIFY
	r := x.review(t, "notify", check)
	assert.False(t, r.GetResults()[0].GetAllowed())
	assert.Zero(t, r.GetResults()[0].GetPrincipalEpoch())
	q := x.recipientQuery(t, other.owner)
	q.Selectors = append(q.Selectors,
		&iamv1.RecipientSelector{Selector: &iamv1.RecipientSelector_RoleId{RoleId: t2ID(t, other.lowRole).String()}},
		&iamv1.RecipientSelector{Selector: &iamv1.RecipientSelector_DepartmentId{DepartmentId: t2ID(t, other.d1).String()}},
	)
	q.RequestedFields = iamv1.RecipientFields_RECIPIENT_FIELDS_EMAIL
	recipients, err := x.rpc.ResolveNotificationRecipients(x.service(t, "notify"), q)
	require.NoError(t, err)
	require.Empty(t, recipients.GetRecipients())
}

func (x *grantITEnv) testRecipientLimit(t *testing.T) {
	t.Helper()
	large := x.dept(t, "上限", x.d1)
	ids := make([]uuid.UUID, biz.MaxRecipients+1)
	for i := range ids {
		ids[i] = idgen.New()
	}
	x.exec(t, `INSERT INTO iam_user
 (id, tenant_id, username, display_name, department_id, password_hash, password_updated_at, created_by, updated_by)
 SELECT uid, ?, 'fixture-' || i, 'test', ?, 'test', ?, 'system:test','system:test'
 FROM unnest(?::uuid[]) WITH ORDINALITY AS fixture(uid,i)`, x.tenant, t2ID(t, large), clock.Real().Now(), db.Array(ids))
	q := x.recipientQuery(t, x.owner)
	q.Selectors[0].Selector = &iamv1.RecipientSelector_DepartmentId{DepartmentId: t2ID(t, large).String()}
	q.OnlyUserIds = []string{t2ID(t, x.owner).String()}
	_, err := x.rpc.ResolveNotificationRecipients(x.service(t, "notify"), q)
	assert.Equal(t, errorx.CodeResourceExhausted, roleITCode(err))
}

func (x *grantITEnv) testTenantEpoch(t *testing.T) {
	t.Helper()
	platform := newTenantITEnv(t, x.e)
	name := "tenants/" + x.tenant.String()
	item := grantITUser(t, 1, x.owner)
	item.Purpose = iamv1.GrantPurpose_GRANT_PURPOSE_SELF_ADDRESS_VERIFY
	first := x.review(t, "notify", item)
	item.ExpectedEpochs = grantITEpochs(first)
	for _, plan := range []string{"plans/basic", "plans/standard"} {
		_, err := platform.tenants.UpdateTenant(platform.operator(t), &iamv1.UpdateTenantRequest{
			Tenant: &iamv1.Tenant{Name: name, Plan: plan},
		})
		require.NoError(t, err)
	}
	restored := x.review(t, "notify", item)
	require.Equal(t, first.GetGrantEpoch()+1, restored.GetGrantEpoch())
	require.False(t, restored.GetResults()[0].GetAllowed())
	item.ExpectedEpochs = nil
	item.ExpectedEpochs = grantITEpochs(x.review(t, "notify", item))
	_, err := platform.tenants.DisableTenant(platform.operator(t), &iamv1.DisableTenantRequest{Name: name})
	require.NoError(t, err)
	off := x.review(t, "notify", item)
	assert.False(t, off.GetEnabled())
	assert.Equal(t, first.GetTenantEpoch()+1, off.GetTenantEpoch())
	q := x.recipientQuery(t, x.owner)
	r, err := x.rpc.ResolveNotificationRecipients(x.service(t, "notify"), q)
	require.NoError(t, err)
	assert.False(t, r.GetEnabled())
	assert.Empty(t, r.GetRecipients())
	_, err = platform.tenants.EnableTenant(platform.operator(t), &iamv1.EnableTenantRequest{Name: name})
	require.NoError(t, err)
	on := x.review(t, "notify", item)
	assert.True(t, on.GetEnabled())
	assert.False(t, on.GetResults()[0].GetAllowed())
	assert.Equal(t, on.GetTenantEpoch(), off.GetTenantEpoch())
	states, err := x.rpc.ListTenantStates(x.service(t, "data"), &iamv1.ListTenantStatesRequest{})
	require.NoError(t, err)
	var found bool
	for _, row := range states.GetTenantStates() {
		if row.GetTenantId() == strings.TrimPrefix(name, "tenants/") {
			found = true
			assert.Equal(t, on.GetTenantEpoch(), row.GetTenantEpoch())
		}
	}
	assert.True(t, found)
}
