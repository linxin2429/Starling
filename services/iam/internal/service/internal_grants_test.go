package service

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	commonv1 "github.com/linxin2429/Starling/api/gen/go/iot/common/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

type grantStats struct {
	caller, grant, recipient string
}

func (s *grantStats) GrantChecked(caller, result string) { s.caller, s.grant = caller, result }
func (s *grantStats) RecipientsResolved(result string)   { s.recipient = result }

func TestGrantOverloadAndValidation(t *testing.T) {
	t.Parallel()
	s := NewInternalService(nil)
	stats := &grantStats{}
	s.SetGrants(nil, stats, 0)
	s.SetRecipients(nil, 0)
	ctx := principal.WithPrincipal(t.Context(), &principal.Principal{Type: principal.TypeService, ID: "notify"})
	s.grantSlots <- struct{}{}
	s.recipientSlots <- struct{}{}
	_, err := s.BatchCheckGrants(ctx, nil)
	assert.Equal(t, errorx.CodeResourceExhausted, errorx.CodeOf(err))
	assert.Equal(t, "notify", stats.caller)
	assert.Equal(t, "error", stats.grant)
	_, err = s.ResolveNotificationRecipients(ctx, nil)
	assert.Equal(t, errorx.CodeResourceExhausted, errorx.CodeOf(err))
	assert.Equal(t, "error", stats.recipient)
	<-s.grantSlots
	<-s.recipientSlots
	tid := uuid.NewString()
	for _, in := range []*iamv1.BatchCheckGrantsRequest{
		nil,
		{TenantId: uuid.Nil.String()},
		{TenantId: tid, Checks: []*iamv1.GrantCheck{nil}},
		{TenantId: tid, Checks: []*iamv1.GrantCheck{{AuthorizerId: uuid.NewString()}}},
		{TenantId: tid, Checks: []*iamv1.GrantCheck{{
			AuthorizerId: uuid.NewString(), PrincipalType: commonv1.PrincipalType_PRINCIPAL_TYPE_APP, AccessKeyRef: "bad",
		}}},
	} {
		_, err = s.BatchCheckGrants(t.Context(), in)
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
		assert.Empty(t, stats.caller)
		assert.Empty(t, s.grantSlots)
	}
	for _, in := range []*iamv1.ResolveNotificationRecipientsRequest{
		nil,
		{TenantId: tid, BusinessId: "bad"},
		{TenantId: tid, Selectors: []*iamv1.RecipientSelector{nil}},
		{TenantId: tid, Selectors: []*iamv1.RecipientSelector{{Selector: &iamv1.RecipientSelector_RoleId{RoleId: "bad"}}}},
		{TenantId: tid, OnlyUserIds: []string{"bad"}},
	} {
		_, err = s.ResolveNotificationRecipients(ctx, in)
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
		assert.Empty(t, s.recipientSlots)
	}
}

func TestGrantServiceConversion(t *testing.T) {
	t.Parallel()
	app, key, dept := uuid.New(), uuid.New(), uuid.New()
	c, err := grantCheckFromProto(&iamv1.GrantCheck{
		CheckId: 1, AuthorizerId: app.String(), PrincipalType: commonv1.PrincipalType_PRINCIPAL_TYPE_APP,
		AppRevision: 10, AccessKeyRef: key.String(), Purpose: iamv1.GrantPurpose_GRANT_PURPOSE_PERMISSIONS,
		ExpectedEpochs:      &iamv1.GrantEpochs{TenantEpoch: 1, PrincipalEpoch: 2, GrantEpoch: 3},
		RequiredPermissions: []string{"data:property:read"},
	})
	require.NoError(t, err)
	assert.Equal(t, biz.GrantSubject{Type: biz.SubjectApp, ID: app}, c.Subject)
	assert.Equal(t, key, c.KeyID)
	assert.Equal(t, &biz.GrantEpochs{Tenant: 1, Principal: 2, Grant: 3}, c.Expected)
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	exp := now.Add(time.Minute)
	resp := grantReviewToProto(&biz.GrantReview{
		TenantID: uuid.New(), Enabled: true, CheckedAt: now, Results: []biz.GrantResult{{
			ID: c.ID, Purpose: c.Purpose, Allowed: true, ExpireAt: &exp,
			Scope: biz.ComposedScope{Scope: biz.DataScopeDepartment, Orgs: []uuid.UUID{dept}},
		}},
	})
	require.Len(t, resp.GetResults(), 1)
	r := resp.GetResults()[0]
	assert.Equal(t, iamv1.DataScope_DATA_SCOPE_DEPARTMENT, r.GetScope())
	assert.Equal(t, []string{dept.String()}, r.GetDepartmentIds())
	assert.Equal(t, exp, r.GetExpireTime().AsTime())
	assert.Equal(t, now, resp.GetCheckTime().AsTime())
}

func epochAdvanced(_ context.Context, _ uuid.UUID, kind biz.EpochKind, id uuid.UUID) ([]biz.EpochStep, error) {
	if kind == biz.EpochOwner {
		kind = biz.EpochUser
	}
	return []biz.EpochStep{{Kind: kind, ID: id, After: 2}}, nil
}
