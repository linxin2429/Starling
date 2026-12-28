package deviceauth

import (
	"context"
	"fmt"

	"google.golang.org/protobuf/types/known/timestamppb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/services/connector/internal/biz/security"
	"github.com/linxin2429/Starling/services/connector/internal/telemetry"
)

// SecurityReporter 只在独立工作池中用 connector 服务身份向 device 上报。
type SecurityReporter struct {
	Client devicev1.InternalServiceClient
	Log    *telemetry.Logger
}

// Report 原样重发固定请求，窗口标识和计数不随重试改变。
func (r SecurityReporter) Report(ctx context.Context, w security.Window) error {
	_, err := r.Client.ReportSecurityWindow(ctx, &devicev1.ReportSecurityWindowRequest{
		TenantId: w.TenantID.String(), BootId: w.BootID.String(), RequestId: w.RequestID.String(),
		WindowStart: timestamppb.New(w.Start), WindowEnd: timestamppb.New(w.End),
		AuthFailures: w.AuthFailures, ShortSessions: w.ShortSessions, Complete: w.Complete, Retired: w.Retired,
	})
	if err != nil {
		r.Log.Failure(ctx, "device_security_report", err)
		return fmt.Errorf("提交设备安全窗口: %w", err)
	}
	return nil
}
