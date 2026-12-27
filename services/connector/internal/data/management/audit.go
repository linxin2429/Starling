package management

import (
	"context"

	connectorv1 "github.com/linxin2429/Starling/api/gen/go/iot/connector/v1"
	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/services/connector/internal/biz/admin"
)

// Auditor 把踢线前后的审计同步发往 AUDIT 流。View 与 RPC 共用同一个会话表示。
type Auditor struct {
	Recorder *audit.DirectRecorder
	View     func(admin.Session) *connectorv1.DeviceSession
}

func entry(s admin.Session, action string) audit.Entry {
	return audit.Entry{
		TenantID: s.TenantID.String(), Entity: "device_session", Action: action,
		ResourceType: "connector.iot/DeviceSession", ResourceName: "deviceSessions/" + s.DeviceID.String(),
		Method: connectorv1.DeviceSessionService_DisconnectDeviceSession_FullMethodName,
	}
}

// Requested 在发出节点控制之前记录完整的断开前快照。
func (a Auditor) Requested(ctx context.Context, s admin.Session) error {
	e := entry(s, "disconnect_requested")
	e.Old = a.View(s)
	return a.Recorder.Publish(ctx, e)
}

// Completed 只记录断开操作的实际结果。会话已结束时没有新值。
func (a Auditor) Completed(ctx context.Context, s admin.Session, reason string) error {
	e := entry(s, "disconnected")
	if reason != "" {
		e.Result = eventv1.AuditRecord_RESULT_FAILED
		e.ErrorReason = reason
	}
	return a.Recorder.Publish(ctx, e)
}
