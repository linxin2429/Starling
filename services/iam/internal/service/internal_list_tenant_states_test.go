package service

import (
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/quota"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

func TestInternalBatchGetTenantQuotas(t *testing.T) {
	t.Parallel()
	e := newTenantSvcEnv(t)
	svc := NewInternalService(nil)
	svc.SetTenantStates(e.uc, e.pager)
	ids, raw := make([]uuid.UUID, 100), make([]string, 100)
	for i := range ids {
		ids[i] = uuid.New()
		raw[i] = ids[i].String()
	}
	for _, invalid := range [][]string{
		{"x"}, {uuid.Nil.String()}, {raw[0], raw[0]}, {raw[0], strings.ToUpper(raw[0])},
	} {
		_, err := svc.BatchGetTenantQuotas(t.Context(), &iamv1.BatchGetTenantQuotasRequest{TenantIds: invalid})
		require.Error(t, err)
	}
	rows := []biz.TenantQuotaInput{
		{ID: ids[3], PlanCode: "basic", Revision: 11, QuotaOverrides: map[string]int64{quota.RulesPerTenant: 7}},
		{ID: ids[1], PlanCode: "basic", Revision: 4},
	}
	e.repo.EXPECT().BatchQuotaInputs(gomock.Any(), ids).Return(rows, nil)
	resp, err := svc.BatchGetTenantQuotas(t.Context(), &iamv1.BatchGetTenantQuotasRequest{TenantIds: raw})
	require.NoError(t, err)
	require.Len(t, resp.GetQuotas(), 2)
	for i, snapshot := range resp.GetQuotas() {
		assert.Equal(t, rows[i].ID.String(), snapshot.GetTenantId())
		assert.Equal(t, "plans/basic", snapshot.GetPlan())
		assert.Equal(t, rows[i].Revision, snapshot.GetRevision())
		require.NoError(t, quota.ValidatePlan(snapshot.GetQuotas()))
	}
	assert.Equal(t, int64(7), resp.GetQuotas()[0].GetQuotas()[quota.RulesPerTenant])
	assert.Equal(t, int64(100), resp.GetQuotas()[1].GetQuotas()[quota.RulesPerTenant])
}

func TestInternalListTenantStates(t *testing.T) {
	t.Parallel()
	e := newTenantSvcEnv(t)
	svc := NewInternalService(nil)
	svc.SetTenantStates(e.uc, e.pager)
	ctx := t.Context()
	a, b, c := uuid.New(), uuid.New(), uuid.New()
	rows := []biz.TenantStateRow{
		{ID: a, State: biz.TenantActive, StorageTier: biz.StorageTierD30, Revision: 1},
		{ID: b, State: biz.TenantDisabled, StorageTier: biz.StorageTierD90, Revision: 5},
		{ID: c, State: biz.TenantActive, StorageTier: biz.StorageTierD1095, Revision: 2},
	}

	// 默认与上限：page_size 为 0 或超过 1000 都按 1000（多取 1 条判断下一页）。
	for _, size := range []int32{0, 5000} {
		e.repo.EXPECT().ListTenantStates(gomock.Any(), uuid.Nil, 1001).Return(rows, nil)
		resp, err := svc.ListTenantStates(ctx, &iamv1.ListTenantStatesRequest{PageSize: size})
		require.NoError(t, err)
		require.Len(t, resp.GetTenantStates(), 3)
		assert.Empty(t, resp.GetNextPageToken(), "没有更多数据")
		assert.Equal(t, &iamv1.TenantState{
			TenantId: b.String(), State: iamv1.Tenant_STATE_DISABLED, StorageTier: iamv1.StorageTier_STORAGE_TIER_D90,
			AggregateVersion: 5,
		}, resp.GetTenantStates()[1])
	}

	// 跨页：游标为上一页最后一个租户 ID。
	e.repo.EXPECT().ListTenantStates(gomock.Any(), uuid.Nil, 3).Return(rows, nil)
	resp, err := svc.ListTenantStates(ctx, &iamv1.ListTenantStatesRequest{PageSize: 2})
	require.NoError(t, err)
	require.Len(t, resp.GetTenantStates(), 2)
	require.NotEmpty(t, resp.GetNextPageToken())
	e.repo.EXPECT().ListTenantStates(gomock.Any(), b, 3).Return(rows[2:], nil)
	resp, err = svc.ListTenantStates(ctx, &iamv1.ListTenantStatesRequest{PageSize: 2, PageToken: resp.GetNextPageToken()})
	require.NoError(t, err)
	require.Len(t, resp.GetTenantStates(), 1)
	assert.Equal(t, c.String(), resp.GetTenantStates()[0].GetTenantId())
	assert.Empty(t, resp.GetNextPageToken())

	e.repo.EXPECT().ListTenantStates(gomock.Any(), uuid.Nil, 1001).Return(nil, nil)
	resp, err = svc.ListTenantStates(ctx, &iamv1.ListTenantStatesRequest{})
	require.NoError(t, err)
	assert.Empty(t, resp.GetTenantStates(), "没有租户时返回空列表")

	// 篡改或不属于本方法的令牌被拒。
	good, err := e.pager.Codec().NextKeyset(true, []string{a.String()}, tenantStatesHash)
	require.NoError(t, err)
	suffix := "AA"
	if strings.HasSuffix(good, suffix) {
		suffix = "BB"
	}
	tampered := good[:len(good)-2] + suffix
	twoKeys, err := e.pager.Codec().Encode(pagination.Token{Keyset: []string{a.String(), b.String()}}, tenantStatesHash)
	require.NoError(t, err)
	notUUID, err := e.pager.Codec().NextKeyset(true, []string{"x"}, tenantStatesHash)
	require.NoError(t, err)
	offset, err := e.pager.Codec().Encode(pagination.Token{Offset: 10}, tenantStatesHash)
	require.NoError(t, err)
	otherHash, err := e.pager.Codec().NextKeyset(true, []string{a.String()}, pagination.FilterHash("plans"))
	require.NoError(t, err)
	for name, tok := range map[string]string{
		"篡改": tampered, "两个键": twoKeys, "键不是 UUID": notUUID, "offset 令牌": offset, "其他查询的令牌": otherHash,
	} {
		_, err := svc.ListTenantStates(ctx, &iamv1.ListTenantStatesRequest{PageToken: tok})
		require.ErrorIs(t, err, pagination.ErrInvalidPageToken, name)
	}

	e.repo.EXPECT().ListTenantStates(gomock.Any(), uuid.Nil, 1001).Return(nil, biz.ErrUnavailable)
	_, err = svc.ListTenantStates(ctx, &iamv1.ListTenantStatesRequest{})
	require.ErrorIs(t, err, biz.ErrUnavailable)
}
