package oss

import (
	"bytes"
	"context"
	"net/http"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/aws/middleware"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// 分片号范围（S3 约定）。除最后一片外，每片至少 5 MiB（由存储在完成时校验）。
const (
	minPartNumber = 1
	maxPartNumber = 10000
)

// Part 是一个已上传的分片。调用方把 upload_id 与全部 Part 保存在检查点中，
// 之后可以在任意进程的客户端上继续上传、完成或中止（分片上传的状态只在存储端）。
type Part struct {
	// Number 为分片号，1～10000。
	Number int32 `json:"number"`
	// ETag 为存储返回的分片 ETag（含引号，原样保存）。
	ETag string `json:"etag"`
}

// CreateMultipartUpload 开始分片上传，返回 upload_id。contentType 为空时由存储取默认值。
func (b *Bucket) CreateMultipartUpload(ctx context.Context, key Key, contentType string) (string, error) {
	var uploadID string
	err := b.do(ctx, "create_multipart", func(ctx context.Context) error {
		if err := checkKey(key); err != nil {
			return err
		}
		in := &s3.CreateMultipartUploadInput{Bucket: aws.String(b.name), Key: aws.String(key.s)}
		if contentType != "" {
			in.ContentType = aws.String(contentType)
		}
		out, err := b.c.api.CreateMultipartUpload(ctx, in)
		if err != nil {
			return err
		}
		uploadID = aws.ToString(out.UploadId)
		if uploadID == "" {
			return errorx.Internal(errorx.ReasonInternal, "对象存储没有返回 upload_id")
		}
		return nil
	})
	return uploadID, err
}

// UploadPart 上传一个分片。以同一分片号重复上传会覆盖之前的内容（步骤重做时结果相同），
// 完成时使用最后一次返回的 ETag。分片上传不存在时返回 NOT_FOUND（ErrNotFound）。
func (b *Bucket) UploadPart(ctx context.Context, key Key, uploadID string, number int32, data []byte) (Part, error) {
	var part Part
	err := b.do(ctx, "upload_part", func(ctx context.Context) error {
		if err := checkUpload(key, uploadID); err != nil {
			return err
		}
		if number < minPartNumber || number > maxPartNumber {
			return errorx.Internal(errorx.ReasonInternal, "分片号必须在 1～10000 之间")
		}
		out, err := b.c.api.UploadPart(ctx, &s3.UploadPartInput{
			Bucket:        aws.String(b.name),
			Key:           aws.String(key.s),
			UploadId:      aws.String(uploadID),
			PartNumber:    aws.Int32(number),
			Body:          bytes.NewReader(data),
			ContentLength: aws.Int64(int64(len(data))),
		})
		if err != nil {
			return err
		}
		part = Part{Number: number, ETag: aws.ToString(out.ETag)}
		return nil
	})
	return part, err
}

// CompleteMultipartUpload 以 parts（分片号严格递增）完成分片上传，对象随即可读。
// 分片上传不存在时返回 NOT_FOUND（ErrNotFound）。对已完成的上传重做「完成」，不同实现可能返回成功
// （SeaweedFS）或 NOT_FOUND（S3 在一段时间后），重做的调用方应在 NOT_FOUND 时以 Head 确认对象存在且大小一致。
func (b *Bucket) CompleteMultipartUpload(ctx context.Context, key Key, uploadID string, parts []Part) error {
	return b.do(ctx, "complete_multipart", func(ctx context.Context) error {
		if err := checkUpload(key, uploadID); err != nil {
			return err
		}
		completed, err := completedParts(parts)
		if err != nil {
			return err
		}
		_, err = b.c.api.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{
			Bucket:          aws.String(b.name),
			Key:             aws.String(key.s),
			UploadId:        aws.String(uploadID),
			MultipartUpload: &types.CompletedMultipartUpload{Parts: completed},
		})
		return err
	})
}

// AbortMultipartUpload 中止分片上传并释放已上传的分片。分片上传不存在时返回 NOT_FOUND（ErrNotFound），
// 调用方可视为已中止。
func (b *Bucket) AbortMultipartUpload(ctx context.Context, key Key, uploadID string) error {
	return b.do(ctx, "abort_multipart", func(ctx context.Context) error {
		if err := checkUpload(key, uploadID); err != nil {
			return err
		}
		out, err := b.c.api.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{
			Bucket:   aws.String(b.name),
			Key:      aws.String(key.s),
			UploadId: aws.String(uploadID),
		})
		if err != nil {
			return err
		}
		// 中止上传没有响应体，只有 204 能确认成功，不能把网关返回的 200 当成已中止。
		resp, ok := middleware.GetRawResponse(out.ResultMetadata).(*smithyhttp.Response)
		if !ok || resp.StatusCode != http.StatusNoContent {
			return errorx.Internal(errorx.ReasonInternal, "对象存储未确认中止分片上传")
		}
		return nil
	})
}

func checkUpload(key Key, uploadID string) error {
	if err := checkKey(key); err != nil {
		return err
	}
	if uploadID == "" {
		return errorx.Internal(errorx.ReasonInternal, "upload_id 不能为空")
	}
	return nil
}

// completedParts 校验分片列表非空、分片号在范围内且严格递增、ETag 非空。
func completedParts(parts []Part) ([]types.CompletedPart, error) {
	if len(parts) == 0 {
		return nil, errorx.Internal(errorx.ReasonInternal, "完成分片上传至少需要一个分片")
	}
	out := make([]types.CompletedPart, 0, len(parts))
	prev := int32(0)
	for _, p := range parts {
		if p.Number < minPartNumber || p.Number > maxPartNumber || p.Number <= prev || p.ETag == "" {
			return nil, errorx.Internal(errorx.ReasonInternal, "分片列表必须按分片号严格递增且带 ETag")
		}
		prev = p.Number
		out = append(out, types.CompletedPart{PartNumber: aws.Int32(p.Number), ETag: aws.String(p.ETag)})
	}
	return out, nil
}
