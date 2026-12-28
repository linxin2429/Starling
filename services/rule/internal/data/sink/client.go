package sink

import (
	"context"

	v1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	biz "github.com/linxin2429/Starling/services/rule/internal/biz/sink"
	wire "github.com/linxin2429/Starling/services/rule/internal/sinkwire"
)

// Client 只为已持有的工作租约申领一次性材料，不缓存或重试响应。
type Client struct{ Rule v1.InternalServiceClient }

// Permit 使用租约内唯一键。服务端从工作表读取地址和用途。
func (c Client) Permit(ctx context.Context, l biz.Lease) (*biz.Material, error) {
	req := &v1.AuthorizeSinkAttemptRequest{
		TenantId: l.TenantID, Group: l.Group, AttemptId: l.AttemptID, RequestId: l.RequestID,
		LeaseGeneration: l.Generation,
	}
	if l.Purpose == biz.ProbeOnly {
		req.Work = &v1.AuthorizeSinkAttemptRequest_TestId{TestId: l.WorkID}
	} else {
		req.Work = &v1.AuthorizeSinkAttemptRequest_DeliveryId{DeliveryId: l.WorkID}
	}
	resp, err := c.Rule.AuthorizeSinkAttempt(ctx, req)
	if err != nil {
		return nil, err
	}
	return wire.Material(l.TenantID, resp)
}
