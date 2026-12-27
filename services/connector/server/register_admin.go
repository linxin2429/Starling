package server

import (
	"fmt"

	connectorv1 "github.com/linxin2429/Starling/api/gen/go/iot/connector/v1"
	"github.com/linxin2429/Starling/pkg/audit"
	"github.com/linxin2429/Starling/services/connector/internal/biz/admin"
	"github.com/linxin2429/Starling/services/connector/internal/data/management"
	"github.com/linxin2429/Starling/services/connector/internal/service"
)

func registerAdmin(d adminDeps) error {
	writer, err := audit.NewDirectRecorder("connector", d.publisher, audit.WithClock(d.app.Clock()))
	if err != nil {
		return fmt.Errorf("connector: 创建会话管理审计: %w", err)
	}
	store := management.NewStore(d.cache)
	useCase := &admin.UseCase{
		Targets:  management.Targets{Device: d.device, Products: d.products},
		Registry: store, Requests: store, Control: d.control, Clock: d.app.Clock(),
		Audit: management.Auditor{Recorder: writer, View: service.DeviceSessionProto},
	}
	connectorv1.RegisterDeviceSessionServiceServer(d.grpc.GRPC(), &service.DeviceSession{
		UseCase: useCase, Logger: d.app.Logger(),
	})
	return nil
}
