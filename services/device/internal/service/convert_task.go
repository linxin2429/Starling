package service

import (
	"fmt"
	"math"
	"time"

	"github.com/google/uuid"
	statuspb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// 导入导出任务的 proto ↔ 领域模型转换（设计第 9.3 节）与审计值编码。任务资源只含结果文件的元数据，不含 URL（ADR-0036）。

// taskStates 是任务状态 → proto 枚举（导入与导出的 State 取值相同）。
var taskStates = map[biz.TaskState]int32{
	biz.TaskQueued: 1, biz.TaskRunning: 2, biz.TaskSucceeded: 3, biz.TaskFailed: 4, biz.TaskCanceled: 5,
}

// taskFilterFields 是任务列表可过滤的字段（AIP-160 子集）：state、create_time（可比较大小）、creator。
var taskFilterFields = map[string]listing.FilterField{
	"state": {}, "create_time": {Ordered: true}, "creator": {},
}

// fileExpiry 返回结果文件的过期时间与是否已过期（biz.TaskUsecase.FileExpiry）。
type fileExpiry func(t *biz.Task) (time.Time, bool)

// importTaskParseName 解析导入任务资源名；非法时按不存在处理。
func importTaskParseName(name string) (uuid.UUID, error) {
	return aip.ParseName(name, biz.ImportTaskCollection,
		biz.ErrDeviceImportTaskNotFound.WithMetadata("device_import_task", name))
}

// exportTaskParseName 解析导出任务资源名；非法时按不存在处理。
func exportTaskParseName(name string) (uuid.UUID, error) {
	return aip.ParseName(name, biz.ExportTaskCollection,
		biz.ErrDeviceExportTaskNotFound.WithMetadata("device_export_task", name))
}

// importFromProto 把 CreateDeviceImportTaskRequest.device_import_task 转换为用例输入（字段格式已由 protovalidate 校验）。
func importFromProto(tenantID uuid.UUID, t *devicev1.DeviceImportTask) (biz.CreateImportInput, error) {
	in := biz.CreateImportInput{TenantID: tenantID}
	var err error
	if in.ProductID, err = aip.ParseName(t.GetProduct(), productCollection,
		biz.ErrDeviceProductNotFound.WithMetadata("product", t.GetProduct())); err != nil {
		return in, err
	}
	if dept := t.GetDepartment(); dept != "" {
		if in.OrgID, err = aip.ParseName(dept, departmentCollection,
			biz.ErrDeviceDepartmentInvalid.WithMetadata("department", dept)); err != nil {
			return in, err
		}
	}
	if in.UploadID, err = uuid.Parse(t.GetUploadId()); err != nil {
		return in, biz.FileInvalid(biz.FileRuleUploadNotFound, 0)
	}
	return in, nil
}

// taskTimes 返回任务的创建、开始与结束时间。
func taskTimes(t *biz.Task) (create, start, end *timestamppb.Timestamp) {
	create = timestamppb.New(t.CreatedAt)
	if t.StartTime != nil {
		start = timestamppb.New(*t.StartTime)
	}
	if t.EndTime != nil {
		end = timestamppb.New(*t.EndTime)
	}
	return create, start, end
}

// taskError 返回失败任务的 error（只在 STATE_FAILED 时填写）。
func taskError(t *biz.Task) (*statuspb.Status, error) {
	if t.State != biz.TaskFailed || len(t.ErrorStatus) == 0 {
		return nil, nil //nolint:nilnil // 没有失败原因
	}
	st := &statuspb.Status{}
	if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(t.ErrorStatus, st); err != nil {
		return nil, fmt.Errorf("device: 解析任务 %s 的错误: %w", t.ID, err)
	}
	return st, nil
}

// resultFile 返回结果文件的元数据（不含 URL）；f 为 nil 时为 nil。
func resultFile(f *biz.TaskFile, t *biz.Task, expiry fileExpiry) *devicev1.TaskResultFile {
	if f == nil {
		return nil
	}
	expire, expired := expiry(t)
	out := &devicev1.TaskResultFile{SizeBytes: f.SizeBytes, Expired: expired}
	if !expire.IsZero() {
		out.ExpireTime = timestamppb.New(expire)
	}
	return out
}

// count32 把计数转换为 int32（超出时取上限）。
func count32[T int | int64](n T) int32 {
	if int64(n) > math.MaxInt32 {
		return math.MaxInt32
	}
	return int32(n)
}

// importTaskToProto 把导入任务转换为 API 表示。
func importTaskToProto(t *biz.Task, expiry fileExpiry) (*devicev1.DeviceImportTask, error) {
	params, err := biz.ImportParamsOf(t)
	if err != nil {
		return nil, err
	}
	res, err := biz.ImportResultOf(t)
	if err != nil {
		return nil, err
	}
	st, err := taskError(t)
	if err != nil {
		return nil, err
	}
	create, start, end := taskTimes(t)
	return &devicev1.DeviceImportTask{
		Name: biz.TaskResourceName(t.Kind, t.ID), State: devicev1.DeviceImportTask_State(taskStates[t.State]),
		ProgressPercent: count32(t.ProgressPercent), CreateTime: create, StartTime: start, EndTime: end,
		Product: productCollection + "/" + params.ProductID.String(), Department: departmentName(params.DepartmentID),
		UploadId: params.UploadID.String(),
		Result: &devicev1.DeviceImportResult{
			TotalRows: count32(res.TotalRows), CreatedCount: count32(res.CreatedCount),
			FailedCount: count32(res.FailedCount), FailureFile: resultFile(res.FailureFile, t, expiry),
			ResultFile: resultFile(res.ResultFile, t, expiry),
		},
		Error: st, CancelRequested: t.CancelRequested, Creator: t.CreatedBy,
	}, nil
}

// exportTaskToProto 把导出任务转换为 API 表示。
func exportTaskToProto(t *biz.Task, expiry fileExpiry) (*devicev1.DeviceExportTask, error) {
	params, err := biz.ExportParamsOf(t)
	if err != nil {
		return nil, err
	}
	res, err := biz.ExportResultOf(t)
	if err != nil {
		return nil, err
	}
	st, err := taskError(t)
	if err != nil {
		return nil, err
	}
	create, start, end := taskTimes(t)
	return &devicev1.DeviceExportTask{
		Name: biz.TaskResourceName(t.Kind, t.ID), State: devicev1.DeviceExportTask_State(taskStates[t.State]),
		ProgressPercent: count32(t.ProgressPercent), CreateTime: create, StartTime: start, EndTime: end,
		Filter: params.Filter,
		Result: &devicev1.DeviceExportResult{
			RowCount: count32(res.RowCount), File: resultFile(res.File, t, expiry),
		},
		Error: st, CancelRequested: t.CancelRequested, Creator: t.CreatedBy,
	}, nil
}

// RegisterTaskAudit 注册任务审计值的编码：任务（按种类转为 DeviceImportTask / DeviceExportTask）、上传地址、下载地址与
// 任务清理的摘要（都不含 URL）。expiry 为结果文件的过期判定（biz.TaskUsecase.FileExpiry）。
func RegisterTaskAudit(c *aip.Codec, expiry func(t *biz.Task) (time.Time, bool)) {
	aip.Register(c, func(v *biz.Task) (proto.Message, error) {
		if v.Kind == biz.TaskKindExport {
			return exportTaskToProto(v, expiry)
		}
		return importTaskToProto(v, expiry)
	})
	aip.Register(c, func(v *biz.ImportUploadAudit) (proto.Message, error) {
		return &devicev1.DeviceImportUploadAuditSummary{
			UploadId: v.UploadID.String(), ContentLengthBytes: v.ContentLength,
			ExpireTime: timestamppb.New(v.ExpireTime),
		}, nil
	})
	aip.Register(c, func(v *biz.TaskDownloadAudit) (proto.Message, error) {
		return &devicev1.DeviceTaskDownloadAuditSummary{
			File: string(v.File), ExpireTime: timestamppb.New(v.ExpireTime),
		}, nil
	})
	aip.Register(c, func(v *biz.TaskCleanupAudit) (proto.Message, error) {
		return &devicev1.DeviceTaskCleanupAuditSummary{
			DeletedCount: count32(v.Deleted), FailedCount: count32(v.Failed),
		}, nil
	})
}
