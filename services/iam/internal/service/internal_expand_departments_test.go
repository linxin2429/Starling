package service

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	iamv1 "github.com/dengxinlin/iot-platform/api/gen/go/iot/iam/v1"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
	"github.com/dengxinlin/iot-platform/services/iam/internal/biz/mock"
)

func TestInternalExpandDepartments(t *testing.T) {
	t.Parallel()
	ctrl := gomock.NewController(t)
	repo := mock.NewMockDepartmentRepo(ctrl)
	vrepo := mock.NewMockVersionRepo(ctrl)
	svc := NewInternalService(nil)
	svc.SetDepartments(biz.NewDepartmentUsecase(biz.DepartmentDeps{
		Tx: snapshotTx{}, Departments: repo, VersionRepo: vrepo,
	}))
	tid, a, b := uuid.New(), uuid.New(), uuid.New()

	vrepo.EXPECT().GetTenantSetting(gomock.Any(), tid).Return(&biz.TenantSetting{OrgTreeVersion: 4}, nil)
	repo.EXPECT().ExpandSubtrees(gomock.Any(), tid, []uuid.UUID{a}, biz.MaxExpandDepartments).Return([]uuid.UUID{a, b}, nil)
	resp, err := svc.ExpandDepartments(t.Context(), &iamv1.ExpandDepartmentsRequest{
		TenantId: tid.String(), DepartmentIds: []string{a.String()},
	})
	require.NoError(t, err)
	assert.Equal(t, []string{a.String(), b.String()}, resp.GetDepartmentIds())
	assert.Equal(t, int64(4), resp.GetOrgTreeVersion())

	for _, req := range []*iamv1.ExpandDepartmentsRequest{
		{TenantId: "bad", DepartmentIds: []string{a.String()}},
		{TenantId: tid.String(), DepartmentIds: []string{"bad"}},
		{TenantId: tid.String()},
	} {
		_, err := svc.ExpandDepartments(t.Context(), req)
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	}
	vrepo.EXPECT().GetTenantSetting(gomock.Any(), tid).Return(nil, biz.ErrTenantNotFound)
	_, err = svc.ExpandDepartments(t.Context(), &iamv1.ExpandDepartmentsRequest{
		TenantId: tid.String(), DepartmentIds: []string{a.String()},
	})
	require.ErrorIs(t, err, biz.ErrTenantNotFound)
}
