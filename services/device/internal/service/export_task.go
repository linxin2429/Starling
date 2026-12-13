package service

import (
	"context"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// DeviceExportTaskService 实现 iot.device.v1.DeviceExportTaskService（设计第 6.9、6.10 节）：只做转换、DSL 错误映射、追加的
// 设备权限码与分页，业务规则在 biz。
type DeviceExportTaskService struct {
	devicev1.UnimplementedDeviceExportTaskServiceServer
	taskService
}

// NewDeviceExportTaskService 创建导出任务服务（参数同 NewDeviceImportTaskService）。
func NewDeviceExportTaskService(uc *biz.TaskUsecase, pager *pagination.Pager, perms PermissionChecker,
) *DeviceExportTaskService {
	return &DeviceExportTaskService{taskService: taskService{uc: uc, pager: pager, perms: perms}}
}

// exportTarget 返回调用方租户与导出任务 ID。
func exportTarget(ctx context.Context, name string) (uuid.UUID, uuid.UUID, error) {
	c, err := CallerFrom(ctx)
	if err != nil {
		return uuid.Nil, uuid.Nil, err
	}
	id, err := exportTaskParseName(name)
	if err != nil {
		return uuid.Nil, uuid.Nil, err
	}
	return c.TenantID, id, nil
}

// CreateDeviceExportTask 实现 DeviceExportTaskService：另需 device:device:read；DSL 错误映射为 field.filter。
func (s *DeviceExportTaskService) CreateDeviceExportTask(ctx context.Context,
	req *devicev1.CreateDeviceExportTaskRequest,
) (*devicev1.DeviceExportTask, error) {
	c, err := s.callerWith(ctx, permDeviceRead)
	if err != nil {
		return nil, err
	}
	t, err := s.uc.CreateExport(ctx, c.TenantID, req.GetDeviceExportTask().GetFilter())
	if err != nil {
		return nil, filterError(err)
	}
	return exportTaskToProto(t, s.uc.FileExpiry)
}

// GetDeviceExportTask 实现 DeviceExportTaskService。
func (s *DeviceExportTaskService) GetDeviceExportTask(ctx context.Context, req *devicev1.GetDeviceExportTaskRequest,
) (*devicev1.DeviceExportTask, error) {
	tenantID, id, err := exportTarget(ctx, req.GetName())
	if err != nil {
		return nil, err
	}
	t, err := s.uc.GetTask(ctx, biz.TaskKindExport, tenantID, id)
	if err != nil {
		return nil, err
	}
	return exportTaskToProto(t, s.uc.FileExpiry)
}

// ListDeviceExportTasks 实现 DeviceExportTaskService。
func (s *DeviceExportTaskService) ListDeviceExportTasks(ctx context.Context,
	req *devicev1.ListDeviceExportTasksRequest,
) (*devicev1.ListDeviceExportTasksResponse, error) {
	rows, next, total, err := s.list(ctx, biz.TaskKindExport, biz.ExportTaskCollection, pagination.Request{
		PageSize: req.GetPageSize(), PageToken: req.GetPageToken(), Skip: req.GetSkip(),
	}, req.GetFilter())
	if err != nil {
		return nil, err
	}
	resp := &devicev1.ListDeviceExportTasksResponse{
		DeviceExportTasks: make([]*devicev1.DeviceExportTask, 0, len(rows)), NextPageToken: next, TotalSize: total,
	}
	for _, t := range rows {
		pt, err := exportTaskToProto(t, s.uc.FileExpiry)
		if err != nil {
			return nil, err
		}
		resp.DeviceExportTasks = append(resp.DeviceExportTasks, pt)
	}
	return resp, nil
}

// CancelDeviceExportTask 实现 DeviceExportTaskService。
func (s *DeviceExportTaskService) CancelDeviceExportTask(ctx context.Context,
	req *devicev1.CancelDeviceExportTaskRequest,
) (*devicev1.DeviceExportTask, error) {
	tenantID, id, err := exportTarget(ctx, req.GetName())
	if err != nil {
		return nil, err
	}
	t, err := s.uc.CancelTask(ctx, biz.TaskKindExport, tenantID, id)
	if err != nil {
		return nil, err
	}
	return exportTaskToProto(t, s.uc.FileExpiry)
}

// GenerateDeviceExportTaskDownloadUrl 实现 DeviceExportTaskService：另需 device:device:read。
//
//nolint:revive // 方法名由 proto 生成的服务接口决定
func (s *DeviceExportTaskService) GenerateDeviceExportTaskDownloadUrl(ctx context.Context,
	req *devicev1.GenerateDeviceExportTaskDownloadUrlRequest,
) (*devicev1.GenerateDeviceExportTaskDownloadUrlResponse, error) {
	if _, err := s.callerWith(ctx, permDeviceRead); err != nil {
		return nil, err
	}
	tenantID, id, err := exportTarget(ctx, req.GetName())
	if err != nil {
		return nil, err
	}
	g, err := s.uc.DownloadURL(ctx, biz.TaskKindExport, tenantID, id, biz.TaskFileDevices)
	if err != nil {
		return nil, err
	}
	return &devicev1.GenerateDeviceExportTaskDownloadUrlResponse{
		DownloadUrl: g.URL.URL, ExpireTime: timestamppb.New(g.URL.Expires),
	}, nil
}
