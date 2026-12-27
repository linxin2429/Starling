// Package service 提供接入节点的会话管理 gRPC 服务。
package service

import (
	"context"
	"log/slog"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	connectorv1 "github.com/linxin2429/Starling/api/gen/go/iot/connector/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/services/connector/internal/biz/admin"
)

// RegisterMessages 注册 connector 领域错误的中英文模板。
func RegisterMessages(c *errorx.Catalog) {
	e := admin.ErrDeviceSessionNotFound
	c.Register(errorx.LangZhCN, map[string]string{e.Reason(): e.Message()})
	c.Register(errorx.LangEnUS, map[string]string{e.Reason(): "Device session not found"})
}

// DeviceSession 实现单台设备的会话查询与踢线接口。
type DeviceSession struct {
	connectorv1.UnimplementedDeviceSessionServiceServer
	UseCase *admin.UseCase
	Logger  *slog.Logger
}

// DeviceSessionProto 返回管理接口与操作审计共用的会话快照。
func DeviceSessionProto(s admin.Session) *connectorv1.DeviceSession {
	id := s.DeviceID.String()
	return &connectorv1.DeviceSession{
		Name: "deviceSessions/" + id, Device: "devices/" + id, ProductKey: s.ProductKey, DeviceName: s.DeviceName,
		Node: s.Node, ConnectionId: s.ConnectionID, Epoch: s.Epoch, MqttVersion: s.MQTTVersion,
		ConnectTime: timestamppb.New(s.ConnectTime),
	}
}

func notFound(name string) *errorx.Error {
	return admin.ErrDeviceSessionNotFound.WithMetadata("device_session", name)
}

func sessionError(name string, err error) error {
	if errorx.IsReason(err, admin.ErrDeviceSessionNotFound.Reason()) {
		return notFound(name)
	}
	return err
}

// GetDeviceSession 只返回当前主体可见的设备会话。
func (s *DeviceSession) GetDeviceSession(ctx context.Context, req *connectorv1.GetDeviceSessionRequest,
) (*connectorv1.DeviceSession, error) {
	name := req.GetName()
	id, err := aip.ParseName(name, "deviceSessions", notFound(name))
	if err != nil {
		return nil, err
	}
	current, err := s.UseCase.Get(ctx, id)
	if err != nil {
		return nil, sessionError(name, err)
	}
	return DeviceSessionProto(current), nil
}

// DisconnectDeviceSession 操作完成后同步处理审计与去重记录的失败，保留原执行结果。
func (s *DeviceSession) DisconnectDeviceSession(ctx context.Context, req *connectorv1.DisconnectDeviceSessionRequest,
) (*connectorv1.DisconnectDeviceSessionResponse, error) {
	name := req.GetName()
	id, err := aip.ParseName(name, "deviceSessions", notFound(name))
	if err != nil {
		return nil, err
	}
	requestID := uuid.Nil
	if raw := req.GetRequestId(); raw != "" {
		requestID, err = uuid.Parse(raw)
		if err != nil || len(raw) != 36 || requestID.Version() != 4 || requestID.Variant() != uuid.RFC4122 {
			return nil, errorx.InvalidField("request_id", "请求 ID 应为 UUIDv4")
		}
	}
	out, err := s.UseCase.Disconnect(ctx, id, requestID)
	if out.AuditError != nil {
		s.Logger.ErrorContext(ctx, "踢线结果审计发布失败", slog.String("resource_name", name), log.Err(out.AuditError))
	}
	if out.RecordError != nil {
		s.Logger.ErrorContext(ctx, "踢线请求结果记录失败", slog.String("resource_name", name), log.Err(out.RecordError))
	}
	if err != nil {
		return nil, sessionError(name, err)
	}
	return &connectorv1.DisconnectDeviceSessionResponse{DeviceSession: DeviceSessionProto(out.Session)}, nil
}
