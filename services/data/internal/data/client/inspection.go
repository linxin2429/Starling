package client

import (
	"context"
	"fmt"

	"github.com/google/uuid"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/inspection"
	"github.com/linxin2429/Starling/services/data/internal/biz/query"
)

// BaselinePage 只以系统身份、固定全状态过滤枚举元数据。连接证据另由明确 ID 强读。
func (d Devices) BaselinePage(ctx context.Context, tenant uuid.UUID, token string) (query.TargetPage, error) {
	if tenant == uuid.Nil {
		return query.TargetPage{}, biz.ErrPermissionDenied
	}
	req := &devicev1.ResolveDeviceTargetsRequest{
		TenantId: tenant.String(), Scope: &devicev1.TargetScope{DataScope: iamv1.DataScope(principal.ScopeAll)},
	}
	sel := query.Selection{PageSize: inspection.PageSize, Enumerate: true, PageToken: token}
	if err := enumerate(req, sel); err != nil {
		return query.TargetPage{}, err
	}
	resp, err := d.RPC.ResolveDeviceTargets(principal.WithToken(ctx, ""), req)
	if err != nil {
		return query.TargetPage{}, fmt.Errorf("device: 枚举基线: %w", err)
	}
	if resp == nil || resp.ExcludedCount != 0 ||
		resp.NextPageToken != "" && (resp.NextPageToken == token || len(resp.Targets) == 0) {
		return query.TargetPage{}, biz.ErrCoverageIncomplete
	}
	return currentPage(resp, sel, inspection.PageSize)
}
