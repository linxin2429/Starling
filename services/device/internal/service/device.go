package service

import (
	"context"
	"fmt"

	"github.com/google/uuid"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/protobuf/types/known/emptypb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// DeviceService 实现 iot.device.v1.DeviceService：只做 proto 与领域对象的转换、掩码、DSL 错误映射与分页令牌，业务规则在
// biz。租户只来自调用主体（第 14 节）；不可见的设备统一返回 DEVICE_NOT_FOUND（RLS + 显式租户条件 + 数据范围）。
type DeviceService struct {
	devicev1.UnimplementedDeviceServiceServer

	uc    *biz.DeviceUsecase
	debug *biz.DebugUsecase
	pager *pagination.Pager
}

// NewDeviceService 创建设备服务；pager 的签名密钥用于列表的键集令牌。
func NewDeviceService(uc *biz.DeviceUsecase, debug *biz.DebugUsecase, pager *pagination.Pager) *DeviceService {
	return &DeviceService{uc: uc, debug: debug, pager: pager}
}

// target 返回调用方租户与资源名中的设备 ID。
func target(ctx context.Context, name string) (uuid.UUID, uuid.UUID, error) {
	caller, err := CallerFrom(ctx)
	if err != nil {
		return uuid.Nil, uuid.Nil, err
	}
	id, err := deviceParseName(name)
	if err != nil {
		return uuid.Nil, uuid.Nil, err
	}
	return caller.TenantID, id, nil
}

// GetDevice 实现 DeviceService。
func (s *DeviceService) GetDevice(ctx context.Context, req *devicev1.GetDeviceRequest) (*devicev1.Device, error) {
	tenantID, id, err := target(ctx, req.GetName())
	if err != nil {
		return nil, err
	}
	d, err := s.uc.Get(ctx, tenantID, id)
	if err != nil {
		return nil, err
	}
	return deviceToProto(d), nil
}

// DebugDevice 以可见设备的身份注入一次模拟上行。幂等结果由 apigw 回放，追踪只补充 mid。
func (s *DeviceService) DebugDevice(ctx context.Context, req *devicev1.DebugDeviceRequest,
) (*devicev1.DebugDeviceResponse, error) {
	tenantID, id, err := target(ctx, req.GetName())
	if err != nil {
		return nil, err
	}
	mid, err := s.debug.Inject(ctx, biz.DebugInput{
		TenantID: tenantID, DeviceID: id, Topic: req.GetTopic(), Payload: req.GetPayload(),
	})
	if mid != uuid.Nil {
		trace.SpanFromContext(ctx).SetAttributes(attribute.String("iot.mid", mid.String()))
	}
	if err != nil {
		return nil, err
	}
	return &devicev1.DebugDeviceResponse{Mid: mid.String()}, nil
}

// ListDevices 实现 DeviceService：DSL 过滤、create_time 键集分页（skip 为游标之后的偏移）与截断计数（D15）。
// 分页令牌绑定租户、规范化条件与排序，条件或排序变化后旧令牌失效。
func (s *DeviceService) ListDevices(ctx context.Context, req *devicev1.ListDevicesRequest,
) (*devicev1.ListDevicesResponse, error) {
	caller, err := CallerFrom(ctx)
	if err != nil {
		return nil, err
	}
	filter, err := s.uc.ParseFilter(req.GetFilter())
	if err != nil {
		return nil, filterError(err)
	}
	asc, order, err := deviceOrder(req.GetOrderBy())
	if err != nil {
		return nil, err
	}
	codec := s.pager.Codec()
	hash := pagination.FilterHash(biz.DeviceCollection, caller.TenantID.String(), filter.String(), order)
	pos, err := codec.Resolve(pagination.Request{
		PageSize: req.GetPageSize(), PageToken: req.GetPageToken(), Skip: req.GetSkip(),
	}, hash)
	if err != nil {
		return nil, err
	}
	after, err := cursorFromKeyset(pos.Keyset)
	if err != nil {
		return nil, err
	}
	list, err := s.uc.List(ctx, biz.DeviceListInput{
		TenantID: caller.TenantID, Filter: filter, After: after, Offset: pos.Offset, Limit: pos.FetchSize(),
		Ascending: asc,
	})
	if err != nil {
		return nil, filterError(err)
	}
	rows := pagination.Trim(pos, list.Devices)
	var last []string
	if len(rows) > 0 {
		last = keysetOf(rows[len(rows)-1])
	}
	next, err := codec.NextKeyset(pos.HasMore(len(list.Devices)), last, hash)
	if err != nil {
		return nil, err
	}
	resp := &devicev1.ListDevicesResponse{
		Devices: make([]*devicev1.Device, 0, len(rows)), NextPageToken: next,
		TotalSize: int32(list.Total), TotalSizeTruncated: list.Truncated, //nolint:gosec // 不超过 MaxCountedDevices
	}
	for _, d := range rows {
		resp.Devices = append(resp.Devices, deviceToProto(d))
	}
	return resp, nil
}

// CreateDevice 实现 DeviceService。响应含 deviceSecret 明文（只此一次）；request_id 只接受不去重。
func (s *DeviceService) CreateDevice(ctx context.Context, req *devicev1.CreateDeviceRequest,
) (*devicev1.CreateDeviceResponse, error) {
	caller, err := CallerFrom(ctx)
	if err != nil {
		return nil, err
	}
	in, err := createFromProto(caller.TenantID, req.GetDevice())
	if err != nil {
		return nil, err
	}
	out, err := s.uc.Create(ctx, in)
	if err != nil {
		return nil, err
	}
	return &devicev1.CreateDeviceResponse{Device: deviceToProto(out.Device), DeviceSecret: out.Secret}, nil
}

// BatchCreateDevices 实现 DeviceService：内层请求的 request_id 必须为空；响应按请求顺序返回设备与明文密钥。
func (s *DeviceService) BatchCreateDevices(ctx context.Context, req *devicev1.BatchCreateDevicesRequest,
) (*devicev1.BatchCreateDevicesResponse, error) {
	caller, err := CallerFrom(ctx)
	if err != nil {
		return nil, err
	}
	items := make([]biz.CreateDeviceInput, len(req.GetRequests()))
	for i, r := range req.GetRequests() {
		if r.GetRequestId() != "" {
			return nil, biz.InvalidField(fmt.Sprintf("requests[%d].request_id", i), "must_be_empty")
		}
		if items[i], err = createFromProto(caller.TenantID, r.GetDevice()); err != nil {
			return nil, err
		}
	}
	out, err := s.uc.BatchCreate(ctx, caller.TenantID, items)
	if err != nil {
		return nil, err
	}
	resp := &devicev1.BatchCreateDevicesResponse{Devices: make([]*devicev1.CreatedDevice, 0, len(out))}
	for _, c := range out {
		resp.Devices = append(resp.Devices, &devicev1.CreatedDevice{
			Device: deviceToProto(c.Device), DeviceSecret: c.Secret,
		})
	}
	return resp, nil
}

// UpdateDevice 实现 DeviceService（掩码只允许 display_name、tags、location、department；"*" 全量替换四者）。
func (s *DeviceService) UpdateDevice(ctx context.Context, req *devicev1.UpdateDeviceRequest,
) (*devicev1.Device, error) {
	pb := req.GetDevice()
	tenantID, id, err := target(ctx, pb.GetName())
	if err != nil {
		return nil, err
	}
	fields, err := deviceUpdateFields(req)
	if err != nil {
		return nil, err
	}
	rev, err := aip.ExpectedRevision(ctx, pb.GetEtag())
	if err != nil {
		return nil, err
	}
	values, err := settingsFromProto(pb)
	if err != nil {
		return nil, err
	}
	d, err := s.uc.Update(ctx, biz.UpdateDeviceInput{
		TenantID: tenantID, ID: id, ExpectedRevision: rev, Fields: fields, Values: values,
	})
	if err != nil {
		return nil, err
	}
	return deviceToProto(d), nil
}

// DeleteDevice 实现 DeviceService。
func (s *DeviceService) DeleteDevice(ctx context.Context, req *devicev1.DeleteDeviceRequest) (*emptypb.Empty, error) {
	tenantID, id, err := target(ctx, req.GetName())
	if err != nil {
		return nil, err
	}
	rev, err := aip.ExpectedRevision(ctx, req.GetEtag())
	if err != nil {
		return nil, err
	}
	if err := s.uc.Delete(ctx, tenantID, id, rev); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

// EnableDevice 实现 DeviceService。
func (s *DeviceService) EnableDevice(ctx context.Context, req *devicev1.EnableDeviceRequest) (*devicev1.Device, error) {
	return s.transition(ctx, req.GetName(), req.GetEtag(), s.uc.Enable)
}

// DisableDevice 实现 DeviceService。
func (s *DeviceService) DisableDevice(ctx context.Context, req *devicev1.DisableDeviceRequest,
) (*devicev1.Device, error) {
	return s.transition(ctx, req.GetName(), req.GetEtag(), s.uc.Disable)
}

// transition 执行启用 / 禁用。
func (s *DeviceService) transition(ctx context.Context, name, etag string,
	fn func(ctx context.Context, tenantID, id uuid.UUID, expectedRevision int64) (*biz.Device, error),
) (*devicev1.Device, error) {
	tenantID, id, err := target(ctx, name)
	if err != nil {
		return nil, err
	}
	rev, err := aip.ExpectedRevision(ctx, etag)
	if err != nil {
		return nil, err
	}
	d, err := fn(ctx, tenantID, id, rev)
	if err != nil {
		return nil, err
	}
	return deviceToProto(d), nil
}

// ResetDeviceSecret 实现 DeviceService（用户与应用主体）。
func (s *DeviceService) ResetDeviceSecret(ctx context.Context, req *devicev1.ResetDeviceSecretRequest,
) (*devicev1.ResetDeviceSecretResponse, error) {
	tenantID, id, err := target(ctx, req.GetName())
	if err != nil {
		return nil, err
	}
	rev, err := aip.ExpectedRevision(ctx, req.GetEtag())
	if err != nil {
		return nil, err
	}
	out, err := s.uc.ResetSecret(ctx, tenantID, id, rev)
	if err != nil {
		return nil, err
	}
	return &devicev1.ResetDeviceSecretResponse{Device: deviceToProto(out.Device), DeviceSecret: out.Secret}, nil
}

// RevealDeviceSecret 实现 DeviceService（只允许不代租户的用户主体；审计提交后才返回明文）。
func (s *DeviceService) RevealDeviceSecret(ctx context.Context, req *devicev1.RevealDeviceSecretRequest,
) (*devicev1.RevealDeviceSecretResponse, error) {
	tenantID, id, err := target(ctx, req.GetName())
	if err != nil {
		return nil, err
	}
	secret, err := s.uc.RevealSecret(ctx, tenantID, id)
	if err != nil {
		return nil, err
	}
	return &devicev1.RevealDeviceSecretResponse{DeviceSecret: secret}, nil
}

// BatchRevealDeviceSecrets 实现 DeviceService：结果按请求顺序。
func (s *DeviceService) BatchRevealDeviceSecrets(ctx context.Context, req *devicev1.BatchRevealDeviceSecretsRequest,
) (*devicev1.BatchRevealDeviceSecretsResponse, error) {
	caller, err := CallerFrom(ctx)
	if err != nil {
		return nil, err
	}
	ids := make([]uuid.UUID, len(req.GetNames()))
	for i, name := range req.GetNames() {
		if ids[i], err = deviceParseName(name); err != nil {
			return nil, err
		}
	}
	out, err := s.uc.BatchRevealSecrets(ctx, caller.TenantID, ids)
	if err != nil {
		return nil, err
	}
	resp := &devicev1.BatchRevealDeviceSecretsResponse{Secrets: make([]*devicev1.DeviceSecret, 0, len(out))}
	for _, r := range out {
		resp.Secrets = append(resp.Secrets, &devicev1.DeviceSecret{
			Device: DeviceName(r.Device.ID), ProductKey: r.Device.ProductKey, DeviceName: r.Device.Name,
			DeviceSecret: r.Secret,
		})
	}
	return resp, nil
}
