package oss

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"io"
	"math"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// ObjectInfo 是对象的元数据（HEAD 的结果）。
type ObjectInfo struct {
	// Size 为对象字节数。
	Size int64
	// ContentType 为对象的 Content-Type。
	ContentType string
	// ETag 为对象的 ETag（含引号，原样返回）。
	ETag string
	// SHA256 为整个对象的 SHA-256（64 位小写十六进制）。无摘要或只有分片组合摘要时为空。
	SHA256 string
	// LastModified 为最后修改时间。
	LastModified time.Time
	// Metadata 为用户元数据（x-amz-meta-* 去掉前缀，键为小写）。
	Metadata map[string]string
}

// Head 返回对象的元数据；对象不存在时返回 NOT_FOUND（ErrNotFound）。HEAD 的响应没有错误码，
// bucket 不存在时同样是 NOT_FOUND；这种部署问题由就绪检查（Checker）暴露。
func (b *Bucket) Head(ctx context.Context, key Key) (ObjectInfo, error) {
	var info ObjectInfo
	err := b.do(ctx, "head", func(ctx context.Context) error {
		if err := checkKey(key); err != nil {
			return err
		}
		out, err := b.c.api.HeadObject(ctx, &s3.HeadObjectInput{
			Bucket: aws.String(b.name), Key: aws.String(key.s), ChecksumMode: types.ChecksumModeEnabled,
		})
		if err != nil {
			return err
		}
		digest, err := fullSHA256(out)
		if err != nil {
			return err
		}
		info = ObjectInfo{
			Size:         aws.ToInt64(out.ContentLength),
			ContentType:  aws.ToString(out.ContentType),
			ETag:         aws.ToString(out.ETag),
			SHA256:       digest,
			LastModified: aws.ToTime(out.LastModified),
			Metadata:     lowerKeys(out.Metadata),
		}
		return nil
	})
	return info, err
}

// fullSHA256 不把分片组合校验和、ETag 或用户元数据当作对象内容的摘要。
func fullSHA256(out *s3.HeadObjectOutput) (string, error) {
	encoded := aws.ToString(out.ChecksumSHA256)
	if encoded == "" || out.ChecksumType == types.ChecksumTypeComposite {
		return "", nil
	}
	if len(encoded) != base64.StdEncoding.EncodedLen(sha256.Size) {
		return "", errorx.Internal(errorx.ReasonInternal, "对象存储返回的 SHA-256 长度错误")
	}
	raw, err := base64.StdEncoding.Strict().DecodeString(encoded)
	if err != nil || len(raw) != sha256.Size {
		return "", errorx.Internal(errorx.ReasonInternal, "对象存储返回的 SHA-256 格式错误")
	}
	return hex.EncodeToString(raw), nil
}

// Get 读取整个对象。对象超过 maxBytes 时不读取内容，返回 FAILED_PRECONDITION（ErrTooLarge）；
// 对象不存在时返回 NOT_FOUND（ErrNotFound）。maxBytes 必须为正数。
func (b *Bucket) Get(ctx context.Context, key Key, maxBytes int64) ([]byte, error) {
	var dst bytes.Buffer
	if err := b.readInto(ctx, key, maxBytes, &dst); err != nil {
		return nil, err
	}
	return dst.Bytes(), nil
}

// Digest 以固定大小的内存缓冲区流式读取对象并计算 SHA-256。
// 上限与 Get 一致，包括存储返回分块传输时的校验，任何错误都不返回部分摘要。
func (b *Bucket) Digest(ctx context.Context, key Key, maxBytes int64) ([sha256.Size]byte, error) {
	var digest [sha256.Size]byte
	h := sha256.New()
	if err := b.readInto(ctx, key, maxBytes, h); err != nil {
		return digest, err
	}
	h.Sum(digest[:0])
	return digest, nil
}

func (b *Bucket) readInto(ctx context.Context, key Key, maxBytes int64, dst io.Writer) error {
	return b.do(ctx, "get", func(ctx context.Context) error {
		if err := checkKey(key); err != nil {
			return err
		}
		if maxBytes <= 0 {
			return errorx.Internal(errorx.ReasonInternal, "读取上限必须为正数")
		}
		out, err := b.c.api.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(b.name), Key: aws.String(key.s)})
		if err != nil {
			return err
		}
		defer func() { _ = out.Body.Close() }() // 只读的响应体，关闭错误不影响结果
		return copyObject(dst, out, maxBytes)
	})
}

func copyObject(dst io.Writer, out *s3.GetObjectOutput, maxBytes int64) error {
	if aws.ToInt64(out.ContentLength) > maxBytes {
		return tooLarge(maxBytes)
	}
	// 分块传输时可能不带 Content-Length，读取时再以 maxBytes+1 截断复核，避免上限为 MaxInt64 时溢出。
	limit := maxBytes
	if limit < math.MaxInt64 {
		limit++
	}
	n, err := io.Copy(dst, io.LimitReader(out.Body, limit))
	if err != nil {
		return fmt.Errorf("读取对象内容: %w", err)
	}
	if n > maxBytes {
		return tooLarge(maxBytes)
	}
	return nil
}

func tooLarge(limit int64) error {
	return errorx.FailedPrecondition(errorx.ReasonPreconditionFailed, "对象超过读取上限").
		WithMetadata("limit_bytes", fmt.Sprint(limit)).WithCause(ErrTooLarge)
}

// Put 写入整个对象（覆盖同名对象）。contentType 为空时由存储取默认值。
func (b *Bucket) Put(ctx context.Context, key Key, data []byte, contentType string) error {
	return b.do(ctx, "put", func(ctx context.Context) error {
		if err := checkKey(key); err != nil {
			return err
		}
		in := &s3.PutObjectInput{
			Bucket:        aws.String(b.name),
			Key:           aws.String(key.s),
			Body:          bytes.NewReader(data),
			ContentLength: aws.Int64(int64(len(data))),
		}
		if contentType != "" {
			in.ContentType = aws.String(contentType)
		}
		_, err := b.c.api.PutObject(ctx, in)
		return err
	})
}

// Delete 删除对象；对象不存在时同样成功（S3 语义）。
func (b *Bucket) Delete(ctx context.Context, key Key) error {
	return b.do(ctx, "delete", func(ctx context.Context) error {
		if err := checkKey(key); err != nil {
			return err
		}
		_, err := b.c.api.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(b.name), Key: aws.String(key.s)})
		return err
	})
}

// lowerKeys 返回键转为小写的副本（HTTP 头不区分大小写，各实现返回的大小写不一）。
func lowerKeys(m map[string]string) map[string]string {
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[strings.ToLower(k)] = v
	}
	return out
}
