package service

import (
	"context"

	"github.com/google/uuid"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

func optionalID(id uuid.UUID) string {
	if id == uuid.Nil {
		return ""
	}
	return id.String()
}

func topologyIDs(ctx context.Context, caller, tenantID, gatewayID string) (uuid.UUID, uuid.UUID, error) {
	tenant, err := scopeTenant(ctx, caller, tenantID)
	if err != nil {
		return uuid.Nil, uuid.Nil, err
	}
	gateway, err := uuid.Parse(gatewayID)
	if err != nil || gateway == uuid.Nil {
		return uuid.Nil, uuid.Nil, biz.InvalidField("gateway_id", "须为非空 UUID")
	}
	return tenant, gateway, nil
}

// BatchResolveSubDevices 仅向 processor 返回无密钥的身份信息。
func (s *InternalService) BatchResolveSubDevices(ctx context.Context, req *devicev1.BatchResolveSubDevicesRequest,
) (*devicev1.BatchResolveSubDevicesResponse, error) {
	tenant, gateway, err := topologyIDs(ctx, "processor", req.GetTenantId(), req.GetGatewayId())
	if err != nil {
		return nil, err
	}
	keys := make([]biz.SubDeviceKey, len(req.GetDevices()))
	for i, q := range req.GetDevices() {
		keys[i] = biz.SubDeviceKey{ProductKey: q.GetProductKey(), DeviceName: q.GetDeviceName()}
	}
	rows, err := s.auth.ResolveSubDevices(ctx, tenant, gateway, keys)
	if err != nil {
		return nil, err
	}
	resp := &devicev1.BatchResolveSubDevicesResponse{
		Results: make([]*devicev1.BatchResolveSubDevicesResponse_Result, len(rows)),
	}
	for i, row := range rows {
		resp.Results[i] = &devicev1.BatchResolveSubDevicesResponse_Result{
			Found: row.Revision > 0, DeviceId: optionalID(row.DeviceID),
			ProductId: optionalID(row.ProductID), Attached: row.Attached, Enabled: row.Enabled, Revision: row.Revision,
		}
	}
	return resp, nil
}

// CheckAttachedProducts 核对 connector 的广播订阅。
func (s *InternalService) CheckAttachedProducts(ctx context.Context, req *devicev1.CheckAttachedProductsRequest,
) (*devicev1.CheckAttachedProductsResponse, error) {
	tenant, gateway, err := topologyIDs(ctx, "connector", req.GetTenantId(), req.GetGatewayId())
	if err != nil {
		return nil, err
	}
	rows, err := s.auth.AttachedProducts(ctx, tenant, gateway, req.GetProductKeys())
	if err != nil {
		return nil, err
	}
	return &devicev1.CheckAttachedProductsResponse{Attached: rows}, nil
}

// BatchGetDeviceGateways 给 alarm 返回同序的归属快照。
func (s *InternalService) BatchGetDeviceGateways(ctx context.Context, req *devicev1.BatchGetDeviceGatewaysRequest,
) (*devicev1.BatchGetDeviceGatewaysResponse, error) {
	tenant, err := scopeTenant(ctx, "alarm", req.GetTenantId())
	if err != nil {
		return nil, err
	}
	ids := make([]uuid.UUID, len(req.GetDeviceIds()))
	for i, raw := range req.GetDeviceIds() {
		if ids[i], err = uuid.Parse(raw); err != nil {
			return nil, biz.InvalidField("device_ids", "须为 UUID")
		}
	}
	rows, err := s.auth.DeviceGateways(ctx, tenant, ids)
	if err != nil {
		return nil, err
	}
	resp := &devicev1.BatchGetDeviceGatewaysResponse{Results: make([]*devicev1.DeviceGateway, len(rows))}
	for i, row := range rows {
		resp.Results[i] = &devicev1.DeviceGateway{
			Found: row.Revision > 0, GatewayId: optionalID(row.GatewayID),
			GatewayProductId: optionalID(row.GatewayProductID), Revision: row.Revision,
		}
	}
	return resp, nil
}
