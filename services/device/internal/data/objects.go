package data

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/oss"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// 任务对象（设计第 8.5 节）：iot-exports 中的上传源文件、导入结果与导出文件，键只由服务端按租户与 ID 拼接（oss.TenantKey
// 校验每段）。预签名使用对外端点，读写使用内部端点；URL 与对象键不写日志（LOG-50）。

// 对象键的固定段与文件类型。
const (
	objectService   = biz.ServiceName
	objectUploads   = "uploads"
	objectImports   = "imports"
	objectExports   = "exports"
	csvContentType  = "text/csv"
	creatorMetadata = "creator"
	csvExtension    = ".csv"
	exportFileName  = string(biz.TaskFileDevices) + csvExtension
)

// errUnknownImportFile 表示导入结果文件名不是 failures / result（编程错误）。
var errUnknownImportFile = errors.New("device: 未知的导入结果文件")

// TaskObjects 实现 biz.TaskObjects（pkg/oss 的 iot-exports bucket 句柄）。
type TaskObjects struct{ bucket *oss.Bucket }

var _ biz.TaskObjects = (*TaskObjects)(nil)

// NewTaskObjects 创建任务对象的读写入口。
func NewTaskObjects(bucket *oss.Bucket) *TaskObjects { return &TaskObjects{bucket: bucket} }

func uploadKey(tenantID, uploadID uuid.UUID) (oss.Key, error) {
	return oss.TenantKey(tenantID, objectService, objectUploads, uploadID.String()+csvExtension)
}

func exportKey(tenantID, taskID uuid.UUID) (oss.Key, error) {
	return oss.TenantKey(tenantID, objectService, objectExports, taskID.String(), exportFileName)
}

// mapObjectError 在 pkg/oss 的错误之上补充 biz 的哨兵（对象不存在、超过读取上限），保留原错误（类别与原因）。
func mapObjectError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, oss.ErrNotFound):
		return errors.Join(biz.ErrObjectNotFound, err)
	case errors.Is(err, oss.ErrTooLarge):
		return errors.Join(biz.ErrObjectTooLarge, err)
	default:
		return err
	}
}

// presigned 转换预签名结果。
func presigned(p oss.PresignedRequest) biz.PresignedURL {
	return biz.PresignedURL{URL: p.URL, Headers: p.Headers, Expires: p.Expires}
}

// PresignUpload 实现 biz.TaskObjects。
func (o *TaskObjects) PresignUpload(ctx context.Context, tenantID, uploadID uuid.UUID, size int64, creator string,
	ttl time.Duration,
) (biz.PresignedURL, error) {
	key, err := uploadKey(tenantID, uploadID)
	if err != nil {
		return biz.PresignedURL{}, err
	}
	p, err := o.bucket.PresignPut(ctx, key, oss.PutURLOptions{
		ContentLength: size, ContentType: csvContentType, Metadata: map[string]string{creatorMetadata: creator},
		Expires: ttl,
	})
	if err != nil {
		return biz.PresignedURL{}, err
	}
	return presigned(p), nil
}

// StatUpload 实现 biz.TaskObjects。
func (o *TaskObjects) StatUpload(ctx context.Context, tenantID, uploadID uuid.UUID) (biz.UploadInfo, error) {
	key, err := uploadKey(tenantID, uploadID)
	if err != nil {
		return biz.UploadInfo{}, err
	}
	info, err := o.bucket.Head(ctx, key)
	if err != nil {
		return biz.UploadInfo{}, mapObjectError(err)
	}
	return biz.UploadInfo{Size: info.Size, Creator: info.Metadata[creatorMetadata]}, nil
}

// ReadUpload 实现 biz.TaskObjects。
func (o *TaskObjects) ReadUpload(ctx context.Context, tenantID, uploadID uuid.UUID, maxBytes int64) ([]byte, error) {
	key, err := uploadKey(tenantID, uploadID)
	if err != nil {
		return nil, err
	}
	data, err := o.bucket.Get(ctx, key, maxBytes)
	return data, mapObjectError(err)
}

// DeleteUpload 实现 biz.TaskObjects。
func (o *TaskObjects) DeleteUpload(ctx context.Context, tenantID, uploadID uuid.UUID) error {
	key, err := uploadKey(tenantID, uploadID)
	if err != nil {
		return err
	}
	return o.bucket.Delete(ctx, key)
}

// PutImportFile 实现 biz.TaskObjects。
func (o *TaskObjects) PutImportFile(ctx context.Context, tenantID, taskID uuid.UUID, file biz.TaskFileName,
	data []byte,
) (string, error) {
	if file != biz.TaskFileFailures && file != biz.TaskFileResult {
		return "", errUnknownImportFile
	}
	key, err := oss.TenantKey(tenantID, objectService, objectImports, taskID.String(), string(file)+csvExtension)
	if err != nil {
		return "", err
	}
	if err := o.bucket.Put(ctx, key, data, csvContentType); err != nil {
		return "", err
	}
	return key.String(), nil
}

// StartExport 实现 biz.TaskObjects。
func (o *TaskObjects) StartExport(ctx context.Context, tenantID, taskID uuid.UUID) (string, error) {
	key, err := exportKey(tenantID, taskID)
	if err != nil {
		return "", err
	}
	return o.bucket.CreateMultipartUpload(ctx, key, csvContentType)
}

// UploadExportPart 实现 biz.TaskObjects。
func (o *TaskObjects) UploadExportPart(ctx context.Context, tenantID, taskID uuid.UUID, uploadID string, number int32,
	data []byte,
) (biz.ExportPart, error) {
	key, err := exportKey(tenantID, taskID)
	if err != nil {
		return biz.ExportPart{}, err
	}
	p, err := o.bucket.UploadPart(ctx, key, uploadID, number, data)
	if err != nil {
		return biz.ExportPart{}, mapObjectError(err)
	}
	return biz.ExportPart{Number: p.Number, ETag: p.ETag, Size: int64(len(data))}, nil
}

// CompleteExport 实现 biz.TaskObjects。
func (o *TaskObjects) CompleteExport(ctx context.Context, tenantID, taskID uuid.UUID, uploadID string,
	parts []biz.ExportPart,
) (string, error) {
	key, err := exportKey(tenantID, taskID)
	if err != nil {
		return "", err
	}
	ps := make([]oss.Part, len(parts))
	for i, p := range parts {
		ps[i] = oss.Part{Number: p.Number, ETag: p.ETag}
	}
	if err := o.bucket.CompleteMultipartUpload(ctx, key, uploadID, ps); err != nil {
		return "", mapObjectError(err)
	}
	return key.String(), nil
}

// StatExport 实现 biz.TaskObjects。
func (o *TaskObjects) StatExport(ctx context.Context, tenantID, taskID uuid.UUID) (string, int64, error) {
	key, err := exportKey(tenantID, taskID)
	if err != nil {
		return "", 0, err
	}
	info, err := o.bucket.Head(ctx, key)
	if err != nil {
		return "", 0, mapObjectError(err)
	}
	return key.String(), info.Size, nil
}

// AbortExport 中止导出文件的分片上传（终态钩子）；分片上传已不存在时视为已中止。
func (o *TaskObjects) AbortExport(ctx context.Context, tenantID, taskID uuid.UUID, uploadID string) error {
	key, err := exportKey(tenantID, taskID)
	if err != nil {
		return err
	}
	if err := o.bucket.AbortMultipartUpload(ctx, key, uploadID); err != nil && !errors.Is(err, oss.ErrNotFound) {
		return err
	}
	return nil
}

// PresignDownload 实现 biz.TaskObjects：键须属于该租户（oss.CheckTenantKey）。
func (o *TaskObjects) PresignDownload(ctx context.Context, tenantID uuid.UUID, key string, ttl time.Duration,
) (biz.PresignedURL, error) {
	k, err := oss.CheckTenantKey(tenantID, key)
	if err != nil {
		return biz.PresignedURL{}, err
	}
	p, err := o.bucket.PresignGet(ctx, k, ttl)
	if err != nil {
		return biz.PresignedURL{}, err
	}
	return presigned(p), nil
}
