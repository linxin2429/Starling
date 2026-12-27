// Package client 把 data 使用的内部服务接口适配为领域端口。
package client

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/data/internal/biz/route"
)

// TenantLister 仅允许调用不含用户信息的租户档位快照方法。
type TenantLister interface {
	ListTenantStates(context.Context, *iamv1.ListTenantStatesRequest, ...grpc.CallOption,
	) (*iamv1.ListTenantStatesResponse, error)
}

// IAM 按每页独立的时限拉取全部租户。
type IAM struct{ Client TenantLister }

// ListStates 不转发最终用户令牌，由 gRPC 拦截器签发 data 服务令牌。
func (i IAM) ListStates(ctx context.Context) ([]route.State, error) {
	ctx = principal.WithToken(ctx, "")
	req := &iamv1.ListTenantStatesRequest{PageSize: 1000}
	seen := make(map[string]bool)
	var states []route.State
	for {
		call, cancel := context.WithTimeout(ctx, 5*time.Second)
		result, err := i.Client.ListTenantStates(call, req)
		cancel()
		if err != nil {
			return nil, fmt.Errorf("iam.ListTenantStates: %w", err)
		}
		for _, s := range result.GetTenantStates() {
			id, err := uuid.Parse(s.GetTenantId())
			if err != nil || id == uuid.Nil || s.GetAggregateVersion() < 1 ||
				iamv1.StorageTier_name[int32(s.GetStorageTier())] == "" || s.GetStorageTier() == 0 {
				return nil, errors.New("iam 返回无效的租户状态")
			}
			states = append(states, route.State{TenantID: id, Tier: strings.ToLower(strings.TrimPrefix(
				s.GetStorageTier().String(), "STORAGE_TIER_")), Version: s.GetAggregateVersion()})
		}
		if result.GetNextPageToken() == "" {
			return states, nil
		}
		if seen[result.GetNextPageToken()] {
			return nil, errors.New("iam 返回重复租户分页令牌")
		}
		req.PageToken = result.GetNextPageToken()
		seen[req.PageToken] = true
	}
}
