package oss

import (
	"context"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// 预签名约束。
const (
	// MaxPresignExpires 是 SigV4 预签名 URL 的最长有效期。
	MaxPresignExpires = 7 * 24 * time.Hour
	// 用户元数据：键数量、键与值长度、总字节数（S3 上限 2 KiB）。
	maxMetadataPairs      = 8
	maxMetadataKeyBytes   = 64
	maxMetadataValueBytes = 256
	maxMetadataBytes      = 2048
)

// PutURLOptions 是预签名 PUT 的参数。ContentLength、ContentType 与 Metadata 都签入 URL：
// 客户端上传时必须原样携带 PresignedRequest.Headers，缺少或改动任一个都会因签名不符被存储拒绝。
type PutURLOptions struct {
	// ContentLength 为上传内容的确切字节数，必须为正数。
	ContentLength int64
	// ContentType 为上传内容的 Content-Type，不能为空。
	ContentType string
	// Metadata 为用户元数据（作为 x-amz-meta-<键> 签入），例如签发者 creator。
	// 键为小写字母、数字与连字符（1～64 字节，以字母或数字开头）；值为可打印 ASCII（≤ 256 字节，首尾不含空格）。
	Metadata map[string]string
	// Expires 为有效期，取值 (0, 7 天]。
	Expires time.Duration
}

// PresignedRequest 是预签名请求。URL 含签名，等同于短期凭据：
// 只交给调用方，不写日志（LOG-50）；String 与 LogValue 均不输出 URL。
type PresignedRequest struct {
	// Method 为 HTTP 方法。
	Method string
	// URL 为预签名 URL（使用 public_endpoint）。
	URL string
	// Headers 为客户端发送请求时必须原样携带的头（不含 Host），头名不区分大小写。
	Headers map[string]string
	// Expires 为过期时间（UTC）：签名时间截断到秒后加有效期，与 URL 实际失效的时间一致。
	Expires time.Time
}

// String 返回不含 URL 的描述。
func (p PresignedRequest) String() string {
	return p.Method + " [REDACTED] expires " + p.Expires.UTC().Format(time.RFC3339)
}

// LogValue 实现 slog.LogValuer：URL 与头的取值脱敏。
func (p PresignedRequest) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("method", p.Method),
		slog.String("url", "[REDACTED]"),
		slog.Time("expires", p.Expires),
	)
}

// PresignPut 签发上传 key 的预签名 PUT。
func (b *Bucket) PresignPut(ctx context.Context, key Key, opts PutURLOptions) (PresignedRequest, error) {
	var req PresignedRequest
	err := b.do(ctx, "presign_put", func(ctx context.Context) error {
		if err := checkKey(key); err != nil {
			return err
		}
		if err := opts.validate(); err != nil {
			return err
		}
		in := &s3.PutObjectInput{
			Bucket:        aws.String(b.name),
			Key:           aws.String(key.s),
			ContentLength: aws.Int64(opts.ContentLength),
			ContentType:   aws.String(opts.ContentType),
		}
		if len(opts.Metadata) > 0 {
			in.Metadata = opts.Metadata
		}
		at := b.c.signingTime()
		out, err := b.c.presign.PresignPutObject(ctx, in, s3.WithPresignExpires(opts.Expires), b.c.signAt(at))
		if err != nil {
			return err
		}
		req = presigned(out.Method, out.URL, out.SignedHeader, at.Add(opts.Expires))
		return nil
	})
	return req, err
}

// PresignGet 签发下载 key 的预签名 GET，expires 取值 (0, 7 天]。不检查对象是否存在。
func (b *Bucket) PresignGet(ctx context.Context, key Key, expires time.Duration) (PresignedRequest, error) {
	var req PresignedRequest
	err := b.do(ctx, "presign_get", func(ctx context.Context) error {
		if err := checkKey(key); err != nil {
			return err
		}
		if err := validateExpires(expires); err != nil {
			return err
		}
		at := b.c.signingTime()
		in := &s3.GetObjectInput{Bucket: aws.String(b.name), Key: aws.String(key.s)}
		out, err := b.c.presign.PresignGetObject(ctx, in, s3.WithPresignExpires(expires), b.c.signAt(at))
		if err != nil {
			return err
		}
		req = presigned(out.Method, out.URL, out.SignedHeader, at.Add(expires))
		return nil
	})
	return req, err
}

// presigned 组装结果；expiresAt 为签名时间（已截断到秒）加有效期，与 URL 实际失效的时间一致。
func presigned(method, url string, signed http.Header, expiresAt time.Time) PresignedRequest {
	headers := make(map[string]string, len(signed))
	for k, v := range signed {
		if strings.EqualFold(k, "Host") || len(v) == 0 {
			continue
		}
		headers[http.CanonicalHeaderKey(k)] = strings.Join(v, ",")
	}
	return PresignedRequest{Method: method, URL: url, Headers: headers, Expires: expiresAt}
}

func validateExpires(d time.Duration) error {
	if d <= 0 || d > MaxPresignExpires {
		return errorx.Internal(errorx.ReasonInternal, "预签名有效期必须在 (0, 7 天] 之间")
	}
	return nil
}

// validate 校验预签名 PUT 参数（调用方的程序错误按 INTERNAL 返回）。
func (o PutURLOptions) validate() error {
	if err := validateExpires(o.Expires); err != nil {
		return err
	}
	if o.ContentLength <= 0 {
		return errorx.Internal(errorx.ReasonInternal, "预签名 PUT 的 Content-Length 必须为正数")
	}
	if o.ContentType == "" || !printableASCII(o.ContentType) {
		return errorx.Internal(errorx.ReasonInternal, "预签名 PUT 的 Content-Type 不合法")
	}
	return validateMetadata(o.Metadata)
}

func validateMetadata(md map[string]string) error {
	if len(md) > maxMetadataPairs {
		return errorx.Internal(errorx.ReasonInternal, "用户元数据最多 8 项")
	}
	total := 0
	for k, v := range md {
		if !metadataKey(k) {
			return errorx.Internal(errorx.ReasonInternal, "用户元数据的键不合法")
		}
		if v == "" || len(v) > maxMetadataValueBytes || !printableASCII(v) || strings.TrimSpace(v) != v {
			return errorx.Internal(errorx.ReasonInternal, "用户元数据的值不合法")
		}
		total += len(k) + len(v)
	}
	if total > maxMetadataBytes {
		return errorx.Internal(errorx.ReasonInternal, "用户元数据超过 2 KiB")
	}
	return nil
}

// metadataKey：小写字母、数字与连字符，以字母或数字开头，1～64 字节（签名时头名统一小写，避免大小写歧义）。
func metadataKey(k string) bool {
	if k == "" || len(k) > maxMetadataKeyBytes || k[0] == '-' {
		return false
	}
	for i := range len(k) {
		c := k[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' {
			return false
		}
	}
	return true
}

func printableASCII(s string) bool {
	for i := range len(s) {
		if s[i] < 0x20 || s[i] > 0x7e {
			return false
		}
	}
	return true
}
