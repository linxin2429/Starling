// Package tenants 通过 iam 内部接口读取接入节点对账所需的租户状态。
package tenants

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/biz/tenants"
)

const pageSize = 1000

// Source 只保留租户标识、启停状态和版本，服务令牌由客户端拦截器注入。
type Source struct {
	client iamv1.InternalServiceClient
}

var _ tenants.Source = (*Source)(nil)

// New 使用装配层提供的 iam 内部客户端。
func New(client iamv1.InternalServiceClient) *Source { return &Source{client: client} }

// List 读取一页权威状态。逐页设置 5 秒时限，整页有效之后才允许持久化。
func (s *Source) List(ctx context.Context, token string) ([]biz.Tenant, string, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	resp, err := s.client.ListTenantStates(ctx, &iamv1.ListTenantStatesRequest{PageSize: pageSize, PageToken: token})
	if err != nil {
		return nil, "", fmt.Errorf("调用 iam ListTenantStates: %w", err)
	}
	rows := resp.GetTenantStates()
	if resp == nil || len(rows) > pageSize {
		return nil, "", errors.New("iam 租户状态分页响应无效")
	}
	page := make([]biz.Tenant, len(rows))
	for i, row := range rows {
		id, err := uuid.Parse(row.GetTenantId())
		if err != nil || id == uuid.Nil || id.String() != row.GetTenantId() {
			return nil, "", errors.New("iam 租户状态的租户 ID 无效")
		}
		if row.GetAggregateVersion() <= 0 {
			return nil, "", errors.New("iam 租户状态版本无效")
		}
		if row.GetState() != iamv1.Tenant_STATE_ACTIVE && row.GetState() != iamv1.Tenant_STATE_DISABLED {
			return nil, "", errors.New("iam 租户状态枚举无效")
		}
		page[i] = biz.Tenant{
			ID: id, Version: row.GetAggregateVersion(), Enabled: row.GetState() == iamv1.Tenant_STATE_ACTIVE,
		}
	}
	return page, resp.GetNextPageToken(), nil
}
