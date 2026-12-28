// Package service 提供 command 的 gRPC 资源接口和事件消费者。
// 只转换契约、分页和消息确认语义，所有状态判定都在领域层完成。
package service

import (
	"context"
	"crypto/sha256"
	"encoding/json/jsontext"

	"github.com/google/uuid"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/command/internal/biz"
)

// Service 实现指令、广播和人工干预接口。
type Service struct {
	commandv1.UnimplementedInternalServiceServer
	commandv1.UnimplementedCommandServiceServer
	commandv1.UnimplementedBroadcastServiceServer
	commandv1.UnimplementedCommandScriptCircuitServiceServer
	use   *biz.UseCase
	pages *pagination.Codec
}

// New 创建命令接口，所有分页令牌使用同一个密钥组并绑定方法和租户。
func New(use *biz.UseCase, pages *pagination.Codec) *Service { return &Service{use: use, pages: pages} }

type identified interface {
	proto.Message
	GetRequestId() string
}

func request(msg identified, method string) (biz.Request, error) {
	key := biz.Request{Method: method}
	if msg.GetRequestId() == "" {
		return key, nil
	}
	id, err := idgen.Parse(msg.GetRequestId())
	if err != nil || id == uuid.Nil {
		return key, errorx.InvalidField("request_id", "请求 ID 不是有效的 UUID")
	}
	key.ID = id
	cloned := proto.Clone(msg)
	ref := cloned.ProtoReflect()
	ref.Clear(ref.Descriptor().Fields().ByName("request_id"))
	encoded, err := proto.MarshalOptions{Deterministic: true}.Marshal(cloned)
	if err != nil {
		return key, errorx.InvalidField("request_id", "无法计算请求摘要").WithCause(err)
	}
	key.Hash = sha256.Sum256(encoded)
	return key, nil
}

type targeted interface {
	identified
	GetDevice() string
}

func (s *Service) send(ctx context.Context, msg targeted, method string, in biz.Input) (*commandv1.Command, error) {
	key, err := request(msg, method)
	if err != nil {
		return nil, err
	}
	missing := biz.ErrDeviceNotFound.WithMetadata("device", msg.GetDevice())
	id, err := aip.ParseName(msg.GetDevice(), "devices", missing)
	if err != nil {
		return nil, err
	}
	in.DeviceID, in.Request = id, key
	return commandResult(s.use.Send(ctx, in))
}

// SetDeviceProperties 设置一个或多个可写属性。
func (s *Service) SetDeviceProperties(ctx context.Context, req *commandv1.SetDevicePropertiesRequest,
) (*commandv1.Command, error) {
	props, err := setProperties(req.GetProperties())
	if err != nil {
		return nil, err
	}
	return s.send(ctx, req, "SetDeviceProperties", biz.Input{
		Kind: biz.Set, Properties: props, TTL: req.GetTtl().AsDuration(),
	})
}

func setProperties(properties *structpb.Struct) (map[string]jsontext.Value, error) {
	fields := properties.GetFields()
	props := make(map[string]jsontext.Value, len(fields))
	for k, v := range fields {
		raw, err := protojson.Marshal(v)
		if err != nil {
			return nil, errorx.InvalidField("properties", "属性取值无效").WithCause(err)
		}
		props[k] = raw
	}
	return props, nil
}

// FetchDeviceProperties 等待设备的属性获取应答。
func (s *Service) FetchDeviceProperties(ctx context.Context, req *commandv1.FetchDevicePropertiesRequest,
) (*commandv1.Command, error) {
	return s.send(ctx, req, "FetchDeviceProperties", biz.Input{
		Kind: biz.Fetch, PropertyIDs: req.GetPropertyIds(), Timeout: req.GetTimeout().AsDuration(),
	})
}

// InvokeDeviceService 的调用模式由发布的物模型决定。
func (s *Service) InvokeDeviceService(ctx context.Context, req *commandv1.InvokeDeviceServiceRequest,
) (*commandv1.Command, error) {
	params, err := invokeParams(req.GetParams())
	if err != nil {
		return nil, err
	}
	return s.send(ctx, req, "InvokeDeviceService", biz.Input{
		Kind: biz.Invoke, ServiceID: req.GetServiceId(), Params: params,
		Timeout: req.GetTimeout().AsDuration(), TTL: req.GetTtl().AsDuration(),
	})
}

func invokeParams(input *structpb.Struct) ([]byte, error) {
	params := []byte("{}")
	if input != nil {
		raw, err := protojson.Marshal(input)
		if err != nil {
			return nil, errorx.InvalidField("params", "服务参数无效").WithCause(err)
		}
		params = raw
	}
	return params, nil
}

// SendDeviceMessage 发送自定义报文，保留 QoS 未指定和显式指定 0 的区别。
func (s *Service) SendDeviceMessage(ctx context.Context, req *commandv1.SendDeviceMessageRequest,
) (*commandv1.Command, error) {
	return s.send(ctx, req, "SendDeviceMessage", biz.Input{
		Kind: biz.Custom, Path: req.GetPath(), QoS: req.Qos, Payload: req.GetPayload(), TTL: req.GetTtl().AsDuration(),
	})
}

// GetCommand 读取主体可见的单条指令。
func (s *Service) GetCommand(ctx context.Context, req *commandv1.GetCommandRequest) (*commandv1.Command, error) {
	id, err := aip.ParseName(req.GetName(), "commands", biz.ErrCommandNotFound.WithMetadata("command", req.GetName()))
	if err != nil {
		return nil, err
	}
	return commandResult(s.use.Get(ctx, id))
}

// CancelCommand 按状态幂等取消。
func (s *Service) CancelCommand(ctx context.Context, req *commandv1.CancelCommandRequest) (*commandv1.Command, error) {
	id, err := aip.ParseName(req.GetName(), "commands", biz.ErrCommandNotFound.WithMetadata("command", req.GetName()))
	if err != nil {
		return nil, err
	}
	return commandResult(s.use.Cancel(ctx, id))
}
