package stage

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/oss"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/export"
)

// ExportBucket 限定服务端固定桶所需的上传、删除与 GET 签名能力。
type ExportBucket interface {
	Bucket
	CreateMultipartUpload(context.Context, oss.Key, string) (string, error)
	UploadPart(context.Context, oss.Key, string, int32, []byte) (oss.Part, error)
	CompleteMultipartUpload(context.Context, oss.Key, string, []oss.Part) error
	AbortMultipartUpload(context.Context, oss.Key, string) error
	Head(context.Context, oss.Key) (oss.ObjectInfo, error)
	PresignGet(context.Context, oss.Key, time.Duration) (oss.PresignedRequest, error)
}

// Exports 只接受业务任务 ID 和尝试 ID，永不签发阶段对象。
type Exports struct{ Bucket ExportBucket }

// Ready 只验证当前已授权租户的暂存前缀，不需要列桶权限。
// 每次探测写入独立尝试键。即使写响应丢失或请求取消，也以独立短超时清理。
func (e Exports) Ready(ctx context.Context, tenant uuid.UUID) (err error) {
	if e.Bucket == nil || tenant == uuid.Nil {
		return biz.ErrUnavailable
	}
	id := idgen.NewString()
	key, err := oss.TenantKey(tenant, "data", "export-stage", "probe", id)
	if err != nil {
		return biz.ErrUnavailable.WithCause(err)
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	defer func() {
		cleanup, stop := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer stop()
		if del := e.Bucket.Delete(cleanup, key); del != nil && !errors.Is(del, oss.ErrNotFound) {
			err = biz.ErrUnavailable.WithCause(errors.Join(err, del))
		}
	}()
	if err = e.Bucket.Put(ctx, key, []byte(id), "application/octet-stream"); err != nil {
		return biz.ErrUnavailable.WithCause(err)
	}
	got, err := e.Bucket.Get(ctx, key, int64(len(id)))
	if err != nil {
		return biz.ErrUnavailable.WithCause(err)
	}
	if string(got) != id {
		return biz.ErrUnavailable
	}
	return nil
}

func (e Exports) key(f export.File, attempt uuid.UUID) (oss.Key, error) {
	if e.Bucket == nil {
		return oss.Key{}, biz.ErrUnavailable
	}
	if f.Tenant == uuid.Nil || f.Task.Version() != 7 || f.Format != export.CSV && f.Format != export.XLSX {
		return oss.Key{}, export.ErrCheckpoint
	}
	folder, name := "export", "result."+f.Format
	if attempt != uuid.Nil {
		if attempt.Version() != 7 {
			return oss.Key{}, export.ErrCheckpoint
		}
		folder, name = "export-stage", attempt.String()
	}
	key, err := oss.TenantKey(f.Tenant, "data", folder, f.Task.String(), name)
	if err != nil {
		return oss.Key{}, export.ErrCheckpoint
	}
	return oss.CheckTenantKey(f.Tenant, key.String())
}

func (e Exports) temporary(f export.File, id uuid.UUID) (oss.Key, error) {
	if id == uuid.Nil {
		return oss.Key{}, export.ErrCheckpoint
	}
	return e.key(f, id)
}

func storageError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, oss.ErrNotFound) || errors.Is(err, oss.ErrTooLarge) {
		return export.ErrCheckpoint
	}
	return biz.ErrUnavailable.WithCause(err)
}

// Begin 为唯一成品键创建分片上传。
func (e Exports) Begin(ctx context.Context, f export.File) (string, error) {
	key, err := e.key(f, uuid.Nil)
	if err != nil {
		return "", err
	}
	mime := "text/csv; charset=utf-8"
	if f.Format == export.XLSX {
		mime = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
	}
	id, err := e.Bucket.CreateMultipartUpload(ctx, key, mime)
	return id, storageError(err)
}

// Put 写入新的独立尝试键。
func (e Exports) Put(ctx context.Context, f export.File, id uuid.UUID, body []byte) error {
	key, err := e.temporary(f, id)
	if err != nil {
		return err
	}
	return storageError(e.Bucket.Put(ctx, key, body, "application/octet-stream"))
}

// Get 按检查点所载实际长度限制流量，摘要由上层复核。
func (e Exports) Get(ctx context.Context, f export.File, id uuid.UUID, n int) ([]byte, error) {
	key, err := e.temporary(f, id)
	if err != nil {
		return nil, err
	}
	b, err := e.Bucket.Get(ctx, key, int64(n))
	return b, storageError(err)
}

// Remove 删除已经退休或已结束的暂存内容。
func (e Exports) Remove(ctx context.Context, f export.File, id uuid.UUID) error {
	key, err := e.temporary(f, id)
	if err != nil {
		return err
	}
	err = e.Bucket.Delete(ctx, key)
	if errors.Is(err, oss.ErrNotFound) {
		return nil
	}
	return storageError(err)
}

// Upload 同一片号覆盖时只使用已校验的已提交字节。
func (e Exports) Upload(ctx context.Context, f export.File, id string, part int, body []byte) (string, error) {
	key, err := e.key(f, uuid.Nil)
	if err != nil {
		return "", err
	}
	if part < 1 || part > 32 {
		return "", export.ErrCheckpoint
	}
	p, err := e.Bucket.UploadPart(ctx, key, id, int32(part), body)
	if err != nil {
		return "", storageError(err)
	}
	if p.Number != int32(part) || p.ETag == "" {
		return "", export.ErrCheckpoint
	}
	return p.ETag, nil
}

// Complete 上传记录已消失时，以本任务从未复用的最终键和精确长度核实丢失响应。
func (e Exports) Complete(ctx context.Context, f export.File, id string, parts []export.Part, n int64) error {
	key, err := e.key(f, uuid.Nil)
	if err != nil {
		return err
	}
	saved := make([]oss.Part, len(parts))
	for i, p := range parts {
		if p.Number != i+1 || p.Number < 1 || p.Number > 32 {
			return export.ErrCheckpoint
		}
		saved[i] = oss.Part{Number: int32(p.Number), ETag: p.ETag}
	}
	if err := e.Bucket.CompleteMultipartUpload(ctx, key, id, saved); err != nil && !errors.Is(err,
		oss.ErrNotFound) {
		return storageError(err)
	}
	return e.Head(ctx, f, n)
}

// Abort 已中止或完成的上传无须再处理。
func (e Exports) Abort(ctx context.Context, f export.File, id string) error {
	key, err := e.key(f, uuid.Nil)
	if err != nil {
		return err
	}
	err = e.Bucket.AbortMultipartUpload(ctx, key, id)
	if errors.Is(err, oss.ErrNotFound) {
		return nil
	}
	return storageError(err)
}

// Head 核对实际成品长度。
func (e Exports) Head(ctx context.Context, f export.File, n int64) error {
	key, err := e.key(f, uuid.Nil)
	if err != nil {
		return err
	}
	info, err := e.Bucket.Head(ctx, key)
	if err != nil {
		return storageError(err)
	}
	if n <= 0 || info.Size != n {
		return export.ErrCheckpoint
	}
	return nil
}

// Sign 只允许在固定成品键上签发不超过五分钟的 GET。
func (e Exports) Sign(ctx context.Context, f export.File, ttl time.Duration) (export.Download, error) {
	key, err := e.key(f, uuid.Nil)
	if err != nil {
		return export.Download{}, err
	}
	if ttl < time.Second || ttl > 5*time.Minute {
		return export.Download{}, biz.ErrExportFileUnavailable
	}
	url, err := e.Bucket.PresignGet(ctx, key, ttl)
	if err != nil {
		return export.Download{}, storageError(err)
	}
	return export.Download{URL: url.URL, Expires: url.Expires}, nil
}
