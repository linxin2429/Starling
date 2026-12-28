package service

import (
	"context"
	"strings"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	datav1 "github.com/linxin2429/Starling/api/gen/go/iot/data/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/data/internal/biz/rollup"
)

// RollupPolicyService 统一管理租户全量范围下的产品策略。
type RollupPolicyService struct {
	datav1.UnimplementedRollupPolicyServiceServer
	Policies rollup.Policies
	Pager    *pagination.Pager
}

func policyProto(p rollup.Policy, err error) (*datav1.RollupPolicy, error) {
	if err != nil {
		return nil, err
	}
	return &datav1.RollupPolicy{
		Name: "rollupPolicies/" + p.ID.String(), Product: "products/" + p.ProductID.String(),
		Enabled: proto.Bool(p.Enabled), PropertyPaths: p.Paths,
		State:    datav1.RollupPolicy_State(datav1.RollupPolicy_State_value["STATE_"+strings.ToUpper(p.State)]),
		Revision: p.Revision, Etag: aip.Etag(p.Revision), CreateTime: queryTime(p.CreatedAt),
		UpdateTime:    queryTime(p.UpdatedAt),
		HourStartTime: queryTime(p.HourStart), DayStartTime: queryTime(p.DayStart),
		LastPublishTime: queryTime(p.LastPublishTime),
		GapCount:        p.GapCount, ErrorReason: p.ErrorReason, SeriesCount: p.SeriesCount,
	}, nil
}

// CreateRollupPolicy 创建租户和产品的唯一配置。
func (s RollupPolicyService) CreateRollupPolicy(ctx context.Context,
	r *datav1.CreateRollupPolicyRequest,
) (*datav1.RollupPolicy, error) {
	req, err := requestID(r.GetRequestId())
	if err != nil {
		return nil, err
	}
	p := r.GetRollupPolicy()
	if p.GetName() != "" {
		return nil, errorx.InvalidField("name", "资源名由服务生成")
	}
	id, err := queryID(p.GetProduct(), "products/", "")
	if err != nil {
		return nil, err
	}
	return policyProto(s.Policies.Change(ctx, req, rollup.Change{
		ProductID: id, Paths: p.GetPropertyPaths(),
		Enabled: p.GetEnabled(), ReplacePaths: true, SetEnabled: true,
	}))
}

// UpdateRollupPolicy 按掩码与可选请求修订，提交到当前持锁的策略上。
func (s RollupPolicyService) UpdateRollupPolicy(ctx context.Context,
	r *datav1.UpdateRollupPolicyRequest,
) (*datav1.RollupPolicy, error) {
	req, err := requestID(r.GetRequestId())
	if err != nil {
		return nil, err
	}
	p := r.GetRollupPolicy()
	id, err := queryID(p.GetName(), "rollupPolicies/", "")
	if err != nil {
		return nil, err
	}
	var product uuid.UUID
	if p.GetProduct() != "" {
		product, err = queryID(p.GetProduct(), "products/", "")
		if err != nil {
			return nil, err
		}
	}
	rev, err := aip.ExpectedRevision(ctx, p.GetEtag())
	if err != nil {
		return nil, err
	}
	fields, err := aip.ResolveMask(r.GetUpdateMask(), p, "enabled", "property_paths")
	if err != nil {
		return nil, err
	}
	in := rollup.Change{ID: id, ProductID: product, ExpectedRevision: rev}
	if aip.MaskHas(fields, "enabled") {
		in.SetEnabled, in.Enabled = true, p.GetEnabled()
	}
	if aip.MaskHas(fields, "property_paths") {
		in.ReplacePaths, in.Paths = true, p.GetPropertyPaths()
	}
	return policyProto(s.Policies.Change(ctx, req, in))
}

// GetRollupPolicy 返回策略及当前覆盖边界。
func (s RollupPolicyService) GetRollupPolicy(ctx context.Context,
	r *datav1.GetRollupPolicyRequest,
) (*datav1.RollupPolicy, error) {
	g, err := s.Policies.Authorize(ctx, "read", false)
	if err != nil {
		return nil, err
	}
	id, err := queryID(r.GetName(), "rollupPolicies/", "")
	if err != nil {
		return nil, err
	}
	return policyProto(s.Policies.Store.GetPolicy(ctx, g.TenantID, id))
}

func policyFilters(conds []listing.FilterCondition) error {
	for i, f := range conds {
		switch f.Field {
		case "product":
			id, err := queryID(f.Value, "products/", "")
			if err != nil {
				return listing.InvalidFilter("需要完整产品名")
			}
			conds[i].Value = id.String()
		case "enabled":
			if f.Value != "true" && f.Value != "false" {
				return listing.InvalidFilter("enabled 仅支持 true 或 false")
			}
		}
	}
	return nil
}

// ListRollupPolicies 按租户、当前授权范围与过滤条件签发分页令牌。
func (s RollupPolicyService) ListRollupPolicies(ctx context.Context,
	r *datav1.ListRollupPoliciesRequest,
) (*datav1.ListRollupPoliciesResponse, error) {
	g, err := s.Policies.Authorize(ctx, "read", false)
	if err != nil {
		return nil, err
	}
	q, page, err := managementQuery(s.Pager, r, g, "rollupPolicies",
		map[string]listing.FilterField{"product": {}, "enabled": {}})
	if err != nil {
		return nil, err
	}
	if err := policyFilters(q.Filter); err != nil {
		return nil, err
	}
	rows, total, err := s.Policies.Store.ListPolicies(ctx, g.TenantID, q)
	if err != nil {
		return nil, err
	}
	rows, next, err := pagination.Finish(s.Pager, page, rows)
	if err != nil {
		return nil, err
	}
	out := &datav1.ListRollupPoliciesResponse{TotalSize: totalSize(total), NextPageToken: next}
	for i := range rows {
		item, _ := policyProto(rows[i], nil)
		out.RollupPolicies = append(out.RollupPolicies, item)
	}
	return out, nil
}
