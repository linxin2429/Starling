package oss

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/linxin2429/Starling/pkg/errorx"
)

// MaxRangeSize 为 GetRange 单次读取的最大字节数。
const MaxRangeSize = 32 << 20

// GetRange 从 offset 开始读取恰好 size 字节。调用方应按已知的对象长度裁剪最后一段。
// 偏移必须非负，大小在 [1, MaxRangeSize] 内。存储忽略 Range、返回错段或短读时不返回部分数据。
func (b *Bucket) GetRange(ctx context.Context, key Key, offset, size int64) ([]byte, error) {
	var dst bytes.Buffer
	err := b.do(ctx, "get_range", func(ctx context.Context) error {
		if err := checkKey(key); err != nil {
			return err
		}
		if size > MaxRangeSize {
			return tooLarge(MaxRangeSize)
		}
		if size <= 0 || offset < 0 || offset > math.MaxInt64-size {
			return errorx.Internal(errorx.ReasonInternal, "对象读取范围不合法")
		}
		end := offset + size - 1
		interval := fmt.Sprintf("%d-%d", offset, end)
		out, err := b.c.api.GetObject(ctx, &s3.GetObjectInput{
			Bucket: aws.String(b.name), Key: aws.String(key.s), Range: aws.String("bytes=" + interval),
		})
		if err != nil {
			return err
		}
		defer func() { _ = out.Body.Close() }()
		// 只按长度判断无法发现中间代理忽略 Range 或返回另一偏移上的等长内容。
		total, ok := strings.CutPrefix(aws.ToString(out.ContentRange), "bytes "+interval+"/")
		length, err := strconv.ParseUint(total, 10, 63)
		if !ok || err != nil || length <= uint64(end) {
			return errorx.FailedPrecondition(errorx.ReasonPreconditionFailed, "对象存储返回的范围与请求不符")
		}
		// 留出 ReadFrom 检查 EOF 所需的空间，避免在读满 32 MiB 时再分配一倍内存。
		dst.Grow(int(size) + bytes.MinRead)
		if err := copyObject(&dst, out, size); err != nil {
			return err
		}
		if int64(dst.Len()) != size {
			return errorx.FailedPrecondition(errorx.ReasonPreconditionFailed, "对象存储返回的分段内容不完整")
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return dst.Bytes(), nil
}
