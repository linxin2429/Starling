package oss

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// S3 单次最多列举或删除 1000 项。
const maxBatchSize = 1000

// Prefix 限定一次列举或中止上传的范围。只能用 TenantPrefix 构造，不能传给单对象操作。
type Prefix struct {
	dir Key
}

// TenantPrefix 以租户 ID 和 1～3 个目录段构造前缀，禁止只按租户列举整个桶中的多个服务。
func TenantPrefix(tenantID uuid.UUID, segments ...string) (Prefix, error) {
	if len(segments) > 3 {
		return Prefix{}, errorx.InvalidArgument(errorx.ReasonInvalidArgument, "对象前缀最多包含三个目录段")
	}
	for _, s := range segments {
		if strings.Contains(s, "..") {
			return Prefix{}, errorx.InvalidArgument(errorx.ReasonInvalidArgument, "对象前缀不能含有连续的点")
		}
	}
	dir, err := TenantKey(tenantID, segments...)
	if err != nil {
		return Prefix{}, err
	}
	return Prefix{dir: dir}, nil
}

// String 返回以斜杠结尾的完整前缀，保证按目录边界匹配。不要写入日志。
func (p Prefix) String() string {
	if p.dir.IsZero() {
		return ""
	}
	return p.dir.String() + "/"
}

// Tenant 返回前缀所属的租户。
func (p Prefix) Tenant() uuid.UUID { return p.dir.Tenant() }

// LogValue 实现 slog.LogValuer，只记录租户段。
func (p Prefix) LogValue() slog.Value { return p.dir.LogValue() }

// checkedKey 在交给清理方前复核存储给出的键，避免错误的列举结果把删除范围扩大到同租户其他目录。
func (p Prefix) checkedKey(raw string) (Key, error) {
	k, err := CheckTenantKey(p.Tenant(), raw)
	if err != nil {
		return Key{}, err
	}
	if !strings.HasPrefix(raw, p.String()) {
		return Key{}, errorx.Internal(errorx.ReasonInternal, "对象存储返回了前缀范围外的键")
	}
	return k, nil
}

// SDK 可能将空响应或网关错误页解析成零值。只有原请求的列举结果才能用于判定清空。
func (b *Bucket) checkListing(prefix Prefix, bucket, returnedPrefix *string, truncated *bool) error {
	if truncated == nil {
		return errorx.Internal(errorx.ReasonInternal, "对象存储的列举结果缺少分页标志")
	}
	if aws.ToString(bucket) != b.name || aws.ToString(returnedPrefix) != prefix.String() {
		return errorx.Internal(errorx.ReasonInternal, "对象存储返回的桶或前缀与请求不符")
	}
	return nil
}

// ListPrefix 列举前缀内的一页对象，limit 范围为 1～1000。首次传空 token，末页返回空 token。
// 边列举边删除时每批都从首页开始，避免删除使续页令牌失效。
func (b *Bucket) ListPrefix(ctx context.Context, prefix Prefix, token string, limit int32) ([]Key, string, error) {
	var keys []Key
	var next string
	err := b.do(ctx, "list_prefix", func(ctx context.Context) error {
		if err := checkKey(prefix.dir); err != nil {
			return err
		}
		if limit <= 0 || limit > maxBatchSize {
			return errorx.InvalidArgument(errorx.ReasonInvalidArgument, "列举对象的条数必须为 1～1000")
		}
		in := &s3.ListObjectsV2Input{Bucket: new(b.name), Prefix: new(prefix.String()), MaxKeys: new(limit)}
		if token != "" {
			in.ContinuationToken = new(token)
		}
		out, err := b.c.api.ListObjectsV2(ctx, in)
		if err != nil {
			return err
		}
		if err := b.checkListing(prefix, out.Name, out.Prefix, out.IsTruncated); err != nil {
			return err
		}
		keys, next, err = prefix.page(out, token, limit)
		return err
	})
	return keys, next, err
}

// page 只有在整页键都正确且分页能推进时才返回这一页。
func (p Prefix) page(out *s3.ListObjectsV2Output, token string, limit int32) ([]Key, string, error) {
	// 未指定分隔符。出现目录汇总意味着有子目录未展开，不能将它判为已清空。
	if len(out.CommonPrefixes) != 0 || len(out.Contents) > int(limit) {
		return nil, "", errorx.Internal(errorx.ReasonInternal, "对象存储的列举结果未按请求范围展开")
	}
	if out.KeyCount == nil || int(*out.KeyCount) != len(out.Contents) {
		return nil, "", errorx.Internal(errorx.ReasonInternal, "对象存储返回的对象数与列表不符")
	}
	next := aws.ToString(out.NextContinuationToken)
	if !*out.IsTruncated && next != "" {
		return nil, "", errorx.Internal(errorx.ReasonInternal, "对象存储在末页返回了续页令牌")
	}
	if *out.IsTruncated && (next == "" || next == token || len(out.Contents) == 0) {
		return nil, "", errorx.Internal(errorx.ReasonInternal, "对象存储未返回可继续的分页结果")
	}
	keys := make([]Key, len(out.Contents))
	for i := range out.Contents {
		k, err := p.checkedKey(aws.ToString(out.Contents[i].Key))
		if err != nil {
			return nil, "", err
		}
		keys[i] = k
	}
	return keys, next, nil
}

// DeleteObjects 一次删除同租户的 1～1000 个对象。先校验整批，再发一次请求。
// 即使 HTTP 状态为 200，也要检查逐项错误和删除回执。部分成功时可用相同键重试。
func (b *Bucket) DeleteObjects(ctx context.Context, tenantID uuid.UUID, keys []Key) error {
	return b.do(ctx, "delete_objects", func(ctx context.Context) error {
		if len(keys) == 0 || len(keys) > maxBatchSize {
			return errorx.InvalidArgument(errorx.ReasonInvalidArgument, "批量删除的对象数必须为 1～1000")
		}
		objects := make([]types.ObjectIdentifier, len(keys))
		pending := make(map[string]int, len(keys))
		for i, key := range keys {
			checked, err := CheckTenantKey(tenantID, key.String())
			if err != nil {
				return err
			}
			objects[i].Key = new(checked.String())
			pending[checked.String()]++
		}
		out, err := b.c.api.DeleteObjects(ctx, &s3.DeleteObjectsInput{
			Bucket: new(b.name), Delete: &types.Delete{Objects: objects},
		})
		if err != nil {
			return err
		}
		if n := len(out.Errors); n > 0 {
			// 逐项错误含对象键和存储端消息，不直接写入错误链。
			return errorx.Internal(errorx.ReasonInternal, "批量删除对象存在失败项").
				WithMetadata("failed_count", strconv.Itoa(n))
		}
		// 回执可乱序，同一个键出现多次时须逐次确认。
		if len(out.Deleted) != len(keys) {
			return errorx.Internal(errorx.ReasonInternal, "批量删除的回执数量与请求不符")
		}
		for i := range out.Deleted {
			key := aws.ToString(out.Deleted[i].Key)
			if pending[key] == 0 {
				return errorx.Internal(errorx.ReasonInternal, "批量删除的回执对象与请求不符")
			}
			pending[key]--
		}
		return nil
	})
}

// AbortUploads 中止前缀下所有未完成的分片上传。用于已停止写入的租户，不依赖生命周期任务。
func (b *Bucket) AbortUploads(ctx context.Context, prefix Prefix) error {
	return b.do(ctx, "abort_uploads", func(ctx context.Context) error {
		if err := checkKey(prefix.dir); err != nil {
			return err
		}
		// 中止后列表会变化，只要还有下一页就重读首页。相同首项再次出现时交给调用方退避重试。
		in := &s3.ListMultipartUploadsInput{
			Bucket: new(b.name), Prefix: new(prefix.String()), MaxUploads: new(int32(maxBatchSize)),
		}
		var previous pendingUpload
		for {
			page, err := b.c.api.ListMultipartUploads(ctx, in)
			if err != nil {
				return err
			}
			if err := b.checkListing(prefix, page.Bucket, page.Prefix, page.IsTruncated); err != nil {
				return err
			}
			hasMarker := aws.ToString(page.NextKeyMarker) != "" || aws.ToString(page.NextUploadIdMarker) != ""
			if !*page.IsTruncated && hasMarker {
				return errorx.Internal(errorx.ReasonInternal, "未完成上传的末页包含续页标记")
			}
			first, err := b.abortPage(ctx, prefix, page, previous)
			if err != nil || !*page.IsTruncated {
				return err
			}
			previous = first
		}
	})
}

// pendingUpload 按对象键、上传标识共同区分一次上传。
type pendingUpload struct {
	key Key
	id  string
}

func (b *Bucket) abortPage(ctx context.Context, prefix Prefix, page *s3.ListMultipartUploadsOutput,
	previous pendingUpload,
) (pendingUpload, error) {
	if len(page.CommonPrefixes) != 0 || len(page.Uploads) > maxBatchSize {
		return pendingUpload{}, errorx.Internal(errorx.ReasonInternal, "未完成上传的列举结果未按请求范围展开")
	}
	if len(page.Uploads) == 0 {
		if *page.IsTruncated {
			return pendingUpload{}, errorx.Internal(errorx.ReasonInternal, "未完成上传的列举结果为空但存在下一页")
		}
		return pendingUpload{}, nil
	}
	// 先核对整页，避免存储返回异常条目时只中止其中一部分。
	uploads := make([]pendingUpload, len(page.Uploads))
	for i := range page.Uploads {
		u := &page.Uploads[i]
		key, err := prefix.checkedKey(aws.ToString(u.Key))
		if err != nil {
			return pendingUpload{}, err
		}
		id := aws.ToString(u.UploadId)
		if err := checkUpload(key, id); err != nil {
			return pendingUpload{}, err
		}
		uploads[i] = pendingUpload{key: key, id: id}
	}
	if uploads[0] == previous {
		return pendingUpload{}, errorx.Unavailable(errorx.ReasonUnavailable, "未完成上传的列举结果没有推进")
	}
	for _, u := range uploads {
		err := b.AbortMultipartUpload(ctx, u.key, u.id)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return pendingUpload{}, err
		}
	}
	return uploads[0], nil
}
