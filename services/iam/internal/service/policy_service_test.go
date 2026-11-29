package service

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/pkg/principal"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz/mock"
)

// policySvcEnv 是 SecurityPolicyService 的测试环境：真实 biz 用例 + mock 仓储，调用方为普通租户的用户。
type policySvcEnv struct {
	versions *mock.MockVersionRepo
	reader   *mock.MockPolicyReader
	repo     *mock.MockSecurityPolicyRepo
	auditor  *mock.MockAuditor
	svc      *SecurityPolicyService
	tenant   uuid.UUID
	ctx      context.Context
}

func newPolicySvcEnv(t *testing.T) *policySvcEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	e := &policySvcEnv{
		versions: mock.NewMockVersionRepo(ctrl), reader: mock.NewMockPolicyReader(ctrl),
		repo: mock.NewMockSecurityPolicyRepo(ctrl), auditor: mock.NewMockAuditor(ctrl), tenant: uuid.New(),
	}
	e.svc = NewSecurityPolicyService(biz.NewPolicyUsecase(biz.PolicyDeps{
		Tx: snapshotTx{}, Versions: biz.NewVersions(e.versions, nil, nil, nil, nil), Reader: e.reader, Repo: e.repo,
		Bounds: biz.DefaultPolicyBounds(), Auditor: e.auditor,
	}))
	e.ctx = principal.WithPrincipal(context.Background(), &principal.Principal{
		Type: principal.TypeUser, ID: uuid.NewString(), TenantID: e.tenant.String(),
	})
	return e
}

func TestPolicyServiceGet(t *testing.T) {
	t.Parallel()
	e := newPolicySvcEnv(t)
	e.reader.EXPECT().GetSecurityPolicy(gomock.Any(), e.tenant).
		Return(&biz.SecurityPolicy{Password: biz.PasswordPolicy{MinLength: 16}, Revision: 3, UpdatedAt: policyTestNow}, nil)
	got, err := e.svc.GetSecurityPolicy(e.ctx, &iamv1.GetSecurityPolicyRequest{Name: "securityPolicy"})
	require.NoError(t, err)
	assert.Equal(t, "securityPolicy", got.GetName())
	assert.Equal(t, int32(16), got.GetPasswordPolicy().GetMinLength())
	assert.Equal(t, int32(3), got.GetPasswordPolicy().GetMinCharacterClasses(), "返回生效策略")
	assert.Equal(t, `"3"`, got.GetEtag())
	assert.Equal(t, policyTestNow, got.GetUpdateTime().AsTime())

	_, err = e.svc.GetSecurityPolicy(context.Background(), &iamv1.GetSecurityPolicyRequest{Name: "securityPolicy"})
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
}

func TestPolicyServiceUpdate(t *testing.T) {
	t.Parallel()
	e := newPolicySvcEnv(t)
	stored := biz.DefaultSecurityPolicy()
	stored.Revision = 3
	e.versions.EXPECT().LockTenantSetting(gomock.Any(), e.tenant).Return(&biz.TenantSetting{}, nil)
	e.reader.EXPECT().GetSecurityPolicy(gomock.Any(), e.tenant).Return(&stored, nil)
	e.repo.EXPECT().UpdateSecurityPolicy(gomock.Any(), e.tenant, gomock.Any()).
		DoAndReturn(func(_ context.Context, _ uuid.UUID, p *biz.SecurityPolicy) (int64, time.Time, error) {
			assert.Equal(t, 6, p.Lockout.MaxFailures)
			return 4, policyTestNow, nil
		})
	e.auditor.EXPECT().Record(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, entries ...biz.AuditEntry) error {
			require.Len(t, entries, 1)
			assert.Equal(t, []string{biz.PolicyFieldMaxFailures}, entries[0].ChangedFields)
			return nil
		})
	got, err := e.svc.UpdateSecurityPolicy(e.ctx, &iamv1.UpdateSecurityPolicyRequest{
		SecurityPolicy: &iamv1.SecurityPolicy{
			Etag: `"3"`, LockoutPolicy: &iamv1.SecurityPolicy_LockoutPolicy{MaxFailures: 6},
		},
	})
	require.NoError(t, err)
	assert.Equal(t, int32(6), got.GetLockoutPolicy().GetMaxFailures())
	assert.Equal(t, `"4"`, got.GetEtag())

	// 转换错误在进入用例之前返回（不读写仓储）。
	_, err = e.svc.UpdateSecurityPolicy(e.ctx, &iamv1.UpdateSecurityPolicyRequest{
		SecurityPolicy: &iamv1.SecurityPolicy{}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"etag"}},
	})
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))

	// 用例错误原样返回。
	e.versions.EXPECT().LockTenantSetting(gomock.Any(), e.tenant).Return(nil, biz.ErrTenantNotFound)
	_, err = e.svc.UpdateSecurityPolicy(e.ctx, &iamv1.UpdateSecurityPolicyRequest{
		SecurityPolicy: &iamv1.SecurityPolicy{PasswordPolicy: &iamv1.SecurityPolicy_PasswordPolicy{MinLength: 14}},
	})
	require.ErrorIs(t, err, biz.ErrTenantNotFound)
}
