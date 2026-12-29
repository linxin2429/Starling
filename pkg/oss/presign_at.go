package oss

import (
	"context"
	"time"
)

// PresignGetAt 从 signedAt 起签发有效期为 expires 的下载地址，签名时间统一取 UTC 整秒。
// 有效期为 1 秒至 7 天，按整秒向下取整。
// 相同的凭据、端点、对象键、签名时间与有效期产生相同的地址。按小时复用地址时，由调用方
// 将 signedAt 向下取整到整点，并为 expires 预留一小时，合计不得超过 MaxPresignExpires。
func (b *Bucket) PresignGetAt(
	ctx context.Context, key Key, signedAt time.Time, expires time.Duration,
) (PresignedRequest, error) {
	return b.presignGet(ctx, key, signedAt, GetURLOptions{Expires: expires})
}
