package data

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"google.golang.org/grpc"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

// TenantSource 以 iam InternalService.ListTenantStates 实现 biz.TenantStateSource（设计第 8.5 节）：经独立连接 iam_internal
// 以 apigw 服务令牌调用；每页的超时由 grpcx 的 timeout（iam_internal.timeout）限定，UNAVAILABLE 按连接配置重试。
type TenantSource struct {
	client iamv1.InternalServiceClient
}

var _ biz.TenantStateSource = (*TenantSource)(nil)

// NewTenantSource 创建租户状态列表来源；conn 为 iam_internal 连接。
func NewTenantSource(conn grpc.ClientConnInterface) (*TenantSource, error) {
	if conn == nil {
		return nil, errors.New("apigw: 租户状态列表需要 iam_internal 连接")
	}
	return &TenantSource{client: iamv1.NewInternalServiceClient(conn)}, nil
}

// tenantStates 是 iam Tenant.State 到封禁条目状态的映射（其余取值视为非法）。
var tenantStates = map[iamv1.Tenant_State]biz.TenantStatus{
	iamv1.Tenant_STATE_ACTIVE:   biz.TenantActive,
	iamv1.Tenant_STATE_DISABLED: biz.TenantDisabled,
}

// ListTenantStates 实现 biz.TenantStateSource：INVALID_ARGUMENT（游标非法或失效）包装为 biz.ErrPageTokenInvalid。
func (s *TenantSource) ListTenantStates(ctx context.Context, pageToken string, pageSize int) (biz.TenantPage, error) {
	resp, err := s.client.ListTenantStates(ctx, &iamv1.ListTenantStatesRequest{
		PageSize:  int32(min(pageSize, 1000)), //nolint:gosec // 页大小已由配置校验限定在 1～1000
		PageToken: pageToken,
	})
	if err != nil {
		if errorx.IsCode(err, errorx.CodeInvalidArgument) {
			return biz.TenantPage{}, fmt.Errorf("%w: %w", biz.ErrPageTokenInvalid, err)
		}
		return biz.TenantPage{}, fmt.Errorf("调用 iam ListTenantStates: %w", err)
	}
	page := biz.TenantPage{
		Records: make([]biz.TenantRecord, 0, len(resp.GetTenantStates())), NextPageToken: resp.GetNextPageToken(),
	}
	for _, ts := range resp.GetTenantStates() {
		id, err := uuid.Parse(ts.GetTenantId())
		if err != nil {
			return biz.TenantPage{}, fmt.Errorf("iam 返回的租户 ID %q 非法: %w", ts.GetTenantId(), err)
		}
		status, ok := tenantStates[ts.GetState()]
		if !ok {
			return biz.TenantPage{}, fmt.Errorf("iam 返回的租户 %s 状态 %s 非法", id, ts.GetState())
		}
		page.Records = append(page.Records, biz.TenantRecord{
			TenantID: id, Entry: biz.TenantEntry{Status: status, Version: ts.GetAggregateVersion()},
		})
	}
	return page, nil
}
