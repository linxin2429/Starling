package biz_test

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
	"github.com/linxin2429/Starling/services/iam/internal/biz/mock"
)

type recipientFixture struct {
	tx                   *fakeTx
	tenant               *biz.Tenant
	sealer               *mock.MockPIISealer
	auditor              *recordingAuditor
	matches              []biz.RecipientMatch
	ids                  []uuid.UUID
	field                biz.RecipientFields
	contacts             map[uuid.UUID]biz.SealedPII
	matchErr, contactErr error
	resolver             *biz.RecipientResolver
}

func (f *recipientFixture) MatchRecipients(_ context.Context, _ uuid.UUID,
	_ []biz.RecipientSelector,
) ([]biz.RecipientMatch, error) {
	return f.matches, f.matchErr
}

func (f *recipientFixture) RecipientContacts(_ context.Context, _ uuid.UUID, ids []uuid.UUID,
	fields biz.RecipientFields,
) (map[uuid.UUID]biz.SealedPII, error) {
	f.ids, f.field = ids, fields
	return f.contacts, f.contactErr
}

func newRecipientFixture(t *testing.T) *recipientFixture {
	t.Helper()
	ctrl := gomock.NewController(t)
	tenants := mock.NewMockTenantReader(ctrl)
	f := &recipientFixture{
		tx: &fakeTx{}, sealer: mock.NewMockPIISealer(ctrl), auditor: &recordingAuditor{},
		tenant: &biz.Tenant{ID: tenantA, TenantEpoch: 5, State: biz.TenantActive},
		matches: []biz.RecipientMatch{
			{UserID: userA, Revision: 17, Indexes: []int32{0, 1, 2}},
			{UserID: userTargetID, Revision: 1, Indexes: []int32{2}},
		},
		contacts: make(map[uuid.UUID]biz.SealedPII),
	}
	tenants.EXPECT().GetTenant(gomock.Any(), tenantA).Return(f.tenant, nil).AnyTimes()
	f.resolver = biz.NewRecipientResolver(f.tx, tenants, f, f.sealer, f.auditor)
	return f
}

func recipientQuery() biz.RecipientQuery {
	return biz.RecipientQuery{
		TenantID: tenantA, BusinessID: uuid.New(), Fields: biz.RecipientNone,
		Selectors: []biz.RecipientSelector{
			{Kind: biz.RecipientUser, ID: userA},
			{Kind: biz.RecipientRole, ID: uuid.New()},
			{Kind: biz.RecipientDepartment, ID: userDeptA, IncludeDescendants: true},
		},
	}
}

func TestRecipientsRejectInvalidCall(t *testing.T) {
	t.Parallel()
	f := newRecipientFixture(t)
	for _, caller := range []string{"alarm", "notify-egress", "rule"} {
		_, err := f.resolver.Resolve(reviewContext(t, caller), recipientQuery())
		assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))
	}
	for _, change := range []func(q *biz.RecipientQuery){
		func(q *biz.RecipientQuery) { q.TenantID = uuid.Nil },
		func(q *biz.RecipientQuery) { q.Fields = 0 },
		func(q *biz.RecipientQuery) { q.Fields = 4 },
		func(q *biz.RecipientQuery) { q.Selectors = nil },
		func(q *biz.RecipientQuery) { q.Selectors = make([]biz.RecipientSelector, 65) },
		func(q *biz.RecipientQuery) { q.Selectors[1].Kind = "phone" },
		func(q *biz.RecipientQuery) { q.Selectors[1].ID = uuid.Nil },
		func(q *biz.RecipientQuery) { q.Selectors[0].IncludeDescendants = true },
		func(q *biz.RecipientQuery) { q.OnlyUsers = []uuid.UUID{uuid.Nil} },
		func(q *biz.RecipientQuery) { q.OnlyUsers = []uuid.UUID{userA, userA} },
		func(q *biz.RecipientQuery) { q.OnlyUsers = make([]uuid.UUID, 501) },
	} {
		q := recipientQuery()
		change(&q)
		_, err := f.resolver.Resolve(reviewContext(t, "notify"), q)
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	}
	assert.Empty(t, f.tx.tenants)
	assert.Zero(t, f.tx.snapshots)
}

func TestRecipientFieldsAndMinimumAudit(t *testing.T) {
	t.Parallel()
	for _, field := range []biz.RecipientFields{biz.RecipientNone, biz.RecipientEmail, biz.RecipientPhone} {
		f := newRecipientFixture(t)
		q := recipientQuery()
		q.OnlyUsers, q.Fields = []uuid.UUID{userA, uuid.New()}, field
		pii := biz.UserPII{Email: "a@example.invalid", Phone: "+12025550120"}
		if field != biz.RecipientNone {
			sealed := biz.SealedPII{EmailCipher: []byte("sealed")}
			if field == biz.RecipientPhone {
				sealed = biz.SealedPII{PhoneCipher: []byte("sealed")}
			}
			f.contacts[userA] = sealed
			f.sealer.EXPECT().Open(gomock.Any(), tenantA, userA, sealed).Return(pii, nil)
		}
		out, err := f.resolver.Resolve(reviewContext(t, "notify"), q)
		require.NoError(t, err)
		require.True(t, out.Enabled)
		assert.Equal(t, int64(5), out.TenantEpoch)
		require.Len(t, out.Recipients, 1)
		want := biz.NotificationRecipient{RecipientMatch: f.matches[0], Available: true}
		switch field {
		case biz.RecipientNone:
			assert.Empty(t, f.ids)
		case biz.RecipientEmail:
			want.Email = pii.Email
		case biz.RecipientPhone:
			want.Phone = pii.Phone
		}
		assert.Equal(t, want, out.Recipients[0])
		if field != biz.RecipientNone {
			assert.Equal(t, []uuid.UUID{userA}, f.ids)
			assert.Equal(t, field, f.field)
		}
		assert.Equal(t, 1, f.tx.snapshots)
		assert.Equal(t, []uuid.UUID{tenantA}, f.tx.tenants)
		require.Len(t, f.auditor.entries, 1)
		assert.Equal(t, &biz.RecipientAudit{
			BusinessID: q.BusinessID, UserSelectors: 1, RoleSelectors: 1,
			DepartmentSelectors: 1, Count: 1, Result: "resolved",
		}, f.auditor.entries[0].New)
	}
}

func TestRecipientsNoDisclosureOnFailure(t *testing.T) {
	t.Parallel()
	boom := errors.New("fixture")
	for name, setup := range map[string]func(f *recipientFixture){
		"缺租户版本":  func(f *recipientFixture) { f.tenant.TenantEpoch = 0 },
		"租户不符":   func(f *recipientFixture) { f.tenant.ID = uuid.New() },
		"选择失败":   func(f *recipientFixture) { f.matchErr = boom },
		"密文读取失败": func(f *recipientFixture) { f.contactErr = boom },
		"密文缺行":   func(*recipientFixture) {},
		"解封失败": func(f *recipientFixture) {
			f.contacts[userA] = biz.SealedPII{PhoneCipher: []byte("sealed")}
			f.sealer.EXPECT().Open(gomock.Any(), tenantA, userA, f.contacts[userA]).Return(biz.UserPII{}, boom)
		},
		"审计失败": func(f *recipientFixture) {
			f.contacts[userA] = biz.SealedPII{PhoneCipher: []byte("sealed")}
			f.sealer.EXPECT().Open(gomock.Any(), tenantA, userA, f.contacts[userA]).
				Return(biz.UserPII{Phone: "+12025550120"}, nil)
			f.auditor.err = boom
		},
		"原名单溢出后求交不生效": func(f *recipientFixture) { f.matches = make([]biz.RecipientMatch, 501) },
	} {
		t.Run(name, func(t *testing.T) {
			f := newRecipientFixture(t)
			q := recipientQuery()
			q.OnlyUsers = []uuid.UUID{userA}
			q.Fields = biz.RecipientPhone
			setup(f)
			res, err := f.resolver.Resolve(reviewContext(t, "notify"), q)
			require.Error(t, err)
			assert.Nil(t, res)
			assert.NotContains(t, err.Error(), "+12025550120")
			if len(f.auditor.entries) > 0 {
				summary := f.auditor.entries[0].New.(*biz.RecipientAudit)
				assert.NotEqual(t, "resolved", summary.Result)
				assert.Zero(t, summary.Count)
			}
		})
	}
}

func TestRecipientsDisabledAndMissingAddress(t *testing.T) {
	t.Parallel()
	f := newRecipientFixture(t)
	q := recipientQuery()
	q.Fields = biz.RecipientPhone
	ctx := reviewContext(t, "notify")
	f.tenant.State = biz.TenantDisabled
	res, err := f.resolver.Resolve(ctx, q)
	require.NoError(t, err)
	assert.False(t, res.Enabled)
	assert.Empty(t, res.Recipients)
	assert.Empty(t, f.ids)
	assert.Equal(t, "tenant_disabled", f.auditor.entries[0].New.(*biz.RecipientAudit).Result)
	f.tenant.State = biz.TenantActive
	f.contacts[userA] = biz.SealedPII{}
	q.OnlyUsers = []uuid.UUID{userA}
	res, err = f.resolver.Resolve(ctx, q)
	require.NoError(t, err)
	require.Len(t, res.Recipients, 1)
	assert.False(t, res.Recipients[0].Available)
	assert.Empty(t, res.Recipients[0].Phone)
}
