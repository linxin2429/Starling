package service

import (
	"context"

	"github.com/google/uuid"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/iam/internal/biz"
)

// tenantStatesPageSize 是 ListTenantStates 的默认与最大页大小（page_size 为 0 或超过它时取它）。
const tenantStatesPageSize = 1000

// tenantStatesHash 是 ListTenantStates 游标的查询条件摘要（无过滤条件，全部租户）。
var tenantStatesHash = pagination.FilterHash("tenantStates")

// SetTenantStates 设置租户状态和配额查询的依赖（注册 InternalService 之前调用）。
func (s *InternalService) SetTenantStates(uc *biz.TenantUsecase, pager *pagination.Pager) {
	s.tenants, s.tenantPager = uc, pager
}

// BatchGetTenantQuotas 按主库快照返回限额，调用方由与 ListTenantStates 相同的鉴权包装器核对。
func (s *InternalService) BatchGetTenantQuotas(ctx context.Context, req *iamv1.BatchGetTenantQuotasRequest) (
	*iamv1.BatchGetTenantQuotasResponse, error,
) {
	ids := make([]uuid.UUID, len(req.GetTenantIds()))
	seen := make(map[uuid.UUID]bool, len(ids))
	for i, raw := range req.GetTenantIds() {
		id, err := uuid.Parse(raw)
		if err != nil || id == uuid.Nil || seen[id] {
			return nil, biz.InvalidField("tenant_ids", "租户 ID 须为互不重复的非零 UUID")
		}
		ids[i], seen[id] = id, true
	}
	rows, err := s.tenants.BatchGetTenantQuotas(ctx, ids)
	if err != nil {
		return nil, err
	}
	out := &iamv1.BatchGetTenantQuotasResponse{Quotas: make([]*iamv1.TenantQuota, len(rows))}
	for i, row := range rows {
		out.Quotas[i] = &iamv1.TenantQuota{
			TenantId: row.ID.String(), Plan: planNamePrefix + row.PlanCode, Quotas: row.Quotas, Revision: row.Revision,
		}
	}
	return out, nil
}

// ListTenantStates 实现 InternalService：按租户 ID 升序的键集分页（游标为上一页最后一个租户 ID，经 Pager 签名），
// 含平台租户，事务外读取平台级表。非法或被篡改的令牌返回 pagination.ErrInvalidPageToken。调用方白名单由 server 的
// 鉴权包装器判定。
func (s *InternalService) ListTenantStates(ctx context.Context, req *iamv1.ListTenantStatesRequest,
) (*iamv1.ListTenantStatesResponse, error) {
	size := int(req.GetPageSize())
	if size <= 0 || size > tenantStatesPageSize {
		size = tenantStatesPageSize
	}
	after := uuid.Nil
	if req.GetPageToken() != "" {
		tok, err := s.tenantPager.Codec().Decode(req.GetPageToken(), tenantStatesHash)
		if err != nil {
			return nil, err
		}
		if len(tok.Keyset) != 1 {
			return nil, pagination.ErrInvalidPageToken
		}
		if after, err = uuid.Parse(tok.Keyset[0]); err != nil {
			return nil, pagination.ErrInvalidPageToken
		}
	}
	rows, err := s.tenants.ListStates(ctx, after, size+1)
	if err != nil {
		return nil, err
	}
	hasMore := len(rows) > size
	if hasMore {
		rows = rows[:size]
	}
	var last []string
	if len(rows) > 0 {
		last = []string{rows[len(rows)-1].ID.String()}
	}
	next, err := s.tenantPager.Codec().NextKeyset(hasMore, last, tenantStatesHash)
	if err != nil {
		return nil, err
	}
	out := &iamv1.ListTenantStatesResponse{
		TenantStates: make([]*iamv1.TenantState, len(rows)), NextPageToken: next,
	}
	for i, r := range rows {
		out.TenantStates[i] = &iamv1.TenantState{
			TenantId: r.ID.String(), State: tenantStates[r.State], StorageTier: storageTiers[r.StorageTier],
			AggregateVersion: r.Revision, TenantEpoch: r.TenantEpoch,
		}
	}
	return out, nil
}
