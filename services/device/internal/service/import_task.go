package service

import (
	"context"

	"github.com/google/uuid"
	"google.golang.org/protobuf/types/known/timestamppb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/pkg/pagination"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// 追加校验的设备权限码（D18、第 9.4 节）：任务权限码不隐含设备权限码。
const (
	permDeviceCreate = "device:device:create"
	permDeviceRead   = "device:device:read"
)

// PermissionChecker 判定主体是否具备权限码（*authz.Authorizer 满足）：任务方法在声明的任务权限码之外另校验设备权限码，
// 缺少时返回 PERMISSION_DENIED。
type PermissionChecker interface {
	Authorize(ctx context.Context, p *principal.Principal, permission string) error
}

// taskService 是导入与导出两个服务共用的部分：用例、列表的分页器（默认 20、上限 100）与追加的权限校验。
type taskService struct {
	uc    *biz.TaskUsecase
	pager *pagination.Pager
	perms PermissionChecker
}

// callerWith 返回调用方，并在 perm 非空时追加校验设备权限码。
func (s *taskService) callerWith(ctx context.Context, perm string) (Caller, error) {
	c, err := CallerFrom(ctx)
	if err != nil {
		return Caller{}, err
	}
	if perm != "" {
		if err := s.perms.Authorize(ctx, c.Principal, perm); err != nil {
			return Caller{}, err
		}
	}
	return c, nil
}

// list 解析过滤条件与分页令牌（绑定集合、租户与过滤条件），列出调用方可见的任务。
func (s *taskService) list(ctx context.Context, kind biz.TaskKind, collection string, req pagination.Request,
	filter string,
) ([]*biz.Task, string, int32, error) {
	c, err := CallerFrom(ctx)
	if err != nil {
		return nil, "", 0, err
	}
	conds, err := listing.ParseFilter(filter, taskFilterFields)
	if err != nil {
		return nil, "", 0, err
	}
	page, err := s.pager.Resolve(req, collection, c.TenantID.String(), filter)
	if err != nil {
		return nil, "", 0, err
	}
	list, err := s.uc.ListTasks(ctx, kind, c.TenantID, conds, page.Listing())
	if err != nil {
		return nil, "", 0, err
	}
	rows, next, err := pagination.Finish(s.pager, page, list.Tasks)
	if err != nil {
		return nil, "", 0, err
	}
	return rows, next, count32(list.Total), nil
}

// DeviceImportTaskService 实现 iot.device.v1.DeviceImportTaskService（设计第 6.8、6.10 节）：只做转换、追加的设备权限码与
// 分页，业务规则在 biz。
type DeviceImportTaskService struct {
	devicev1.UnimplementedDeviceImportTaskServiceServer
	taskService
}

// NewDeviceImportTaskService 创建导入任务服务；pager 为任务列表的分页器（WithPageSizeLimits(20, 100)），perms 为设备权限码的
// 追加校验。
func NewDeviceImportTaskService(uc *biz.TaskUsecase, pager *pagination.Pager, perms PermissionChecker,
) *DeviceImportTaskService {
	return &DeviceImportTaskService{taskService: taskService{uc: uc, pager: pager, perms: perms}}
}

// importTarget 返回调用方租户与导入任务 ID。
func importTarget(ctx context.Context, name string) (uuid.UUID, uuid.UUID, error) {
	c, err := CallerFrom(ctx)
	if err != nil {
		return uuid.Nil, uuid.Nil, err
	}
	id, err := importTaskParseName(name)
	if err != nil {
		return uuid.Nil, uuid.Nil, err
	}
	return c.TenantID, id, nil
}

// GenerateDeviceImportUploadUrl 实现 DeviceImportTaskService：另需 device:device:create。
//
//nolint:revive // 方法名由 proto 生成的服务接口决定
func (s *DeviceImportTaskService) GenerateDeviceImportUploadUrl(ctx context.Context,
	req *devicev1.GenerateDeviceImportUploadUrlRequest,
) (*devicev1.GenerateDeviceImportUploadUrlResponse, error) {
	c, err := s.callerWith(ctx, permDeviceCreate)
	if err != nil {
		return nil, err
	}
	g, err := s.uc.GenerateUploadURL(ctx, c.TenantID, req.GetContentLengthBytes())
	if err != nil {
		return nil, err
	}
	return &devicev1.GenerateDeviceImportUploadUrlResponse{
		UploadId: g.UploadID.String(), UploadUrl: g.URL.URL, Headers: g.URL.Headers,
		ExpireTime: timestamppb.New(g.URL.Expires),
	}, nil
}

// CreateDeviceImportTask 实现 DeviceImportTaskService：另需 device:device:create；request_id 只接受不去重。
func (s *DeviceImportTaskService) CreateDeviceImportTask(ctx context.Context,
	req *devicev1.CreateDeviceImportTaskRequest,
) (*devicev1.DeviceImportTask, error) {
	c, err := s.callerWith(ctx, permDeviceCreate)
	if err != nil {
		return nil, err
	}
	in, err := importFromProto(c.TenantID, req.GetDeviceImportTask())
	if err != nil {
		return nil, err
	}
	t, err := s.uc.CreateImport(ctx, in)
	if err != nil {
		return nil, err
	}
	return importTaskToProto(t, s.uc.FileExpiry)
}

// GetDeviceImportTask 实现 DeviceImportTaskService。
func (s *DeviceImportTaskService) GetDeviceImportTask(ctx context.Context, req *devicev1.GetDeviceImportTaskRequest,
) (*devicev1.DeviceImportTask, error) {
	tenantID, id, err := importTarget(ctx, req.GetName())
	if err != nil {
		return nil, err
	}
	t, err := s.uc.GetTask(ctx, biz.TaskKindImport, tenantID, id)
	if err != nil {
		return nil, err
	}
	return importTaskToProto(t, s.uc.FileExpiry)
}

// ListDeviceImportTasks 实现 DeviceImportTaskService：按创建时间倒序，过滤 state、create_time、creator。
func (s *DeviceImportTaskService) ListDeviceImportTasks(ctx context.Context,
	req *devicev1.ListDeviceImportTasksRequest,
) (*devicev1.ListDeviceImportTasksResponse, error) {
	rows, next, total, err := s.list(ctx, biz.TaskKindImport, biz.ImportTaskCollection, pagination.Request{
		PageSize: req.GetPageSize(), PageToken: req.GetPageToken(), Skip: req.GetSkip(),
	}, req.GetFilter())
	if err != nil {
		return nil, err
	}
	resp := &devicev1.ListDeviceImportTasksResponse{
		DeviceImportTasks: make([]*devicev1.DeviceImportTask, 0, len(rows)), NextPageToken: next, TotalSize: total,
	}
	for _, t := range rows {
		pt, err := importTaskToProto(t, s.uc.FileExpiry)
		if err != nil {
			return nil, err
		}
		resp.DeviceImportTasks = append(resp.DeviceImportTasks, pt)
	}
	return resp, nil
}

// CancelDeviceImportTask 实现 DeviceImportTaskService。
func (s *DeviceImportTaskService) CancelDeviceImportTask(ctx context.Context,
	req *devicev1.CancelDeviceImportTaskRequest,
) (*devicev1.DeviceImportTask, error) {
	tenantID, id, err := importTarget(ctx, req.GetName())
	if err != nil {
		return nil, err
	}
	t, err := s.uc.CancelTask(ctx, biz.TaskKindImport, tenantID, id)
	if err != nil {
		return nil, err
	}
	return importTaskToProto(t, s.uc.FileExpiry)
}

// importFiles 是下载文件的 proto 枚举 → 结果文件。
var importFiles = map[devicev1.GenerateDeviceImportTaskDownloadUrlRequest_File]biz.TaskFileName{
	devicev1.GenerateDeviceImportTaskDownloadUrlRequest_FILE_FAILURES: biz.TaskFileFailures,
	devicev1.GenerateDeviceImportTaskDownloadUrlRequest_FILE_RESULT:   biz.TaskFileResult,
}

// GenerateDeviceImportTaskDownloadUrl 实现 DeviceImportTaskService。
//
//nolint:revive // 方法名由 proto 生成的服务接口决定
func (s *DeviceImportTaskService) GenerateDeviceImportTaskDownloadUrl(ctx context.Context,
	req *devicev1.GenerateDeviceImportTaskDownloadUrlRequest,
) (*devicev1.GenerateDeviceImportTaskDownloadUrlResponse, error) {
	tenantID, id, err := importTarget(ctx, req.GetName())
	if err != nil {
		return nil, err
	}
	file, ok := importFiles[req.GetFile()]
	if !ok {
		return nil, biz.InvalidField("file", "须为 FILE_FAILURES 或 FILE_RESULT")
	}
	g, err := s.uc.DownloadURL(ctx, biz.TaskKindImport, tenantID, id, file)
	if err != nil {
		return nil, err
	}
	return &devicev1.GenerateDeviceImportTaskDownloadUrlResponse{
		DownloadUrl: g.URL.URL, ExpireTime: timestamppb.New(g.URL.Expires),
	}, nil
}
