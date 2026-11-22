package service

import (
	"context"
	"strconv"
	"strings"

	"google.golang.org/grpc/metadata"

	"github.com/dengxinlin/iot-platform/services/iam/internal/biz"
)

// Etag 由资源的 revision 生成 etag（API-40：对客户端不透明；带引号，可直接用作 HTTP If-Match）。
func Etag(revision int64) string {
	return `"` + strconv.FormatInt(revision, 10) + `"`
}

// ExpectedRevision 返回请求期望的 revision（API-41）：优先取请求中的 etag，为空时取 metadata if-match；
// 都为空返回 0，表示不做乐观锁校验（按最后写入为准，API-42）。etag 无法解析时返回 biz.ErrConflict：
// 它不可能与任何 revision 匹配。
func ExpectedRevision(ctx context.Context, etag string) (int64, error) {
	if etag == "" {
		if md, ok := metadata.FromIncomingContext(ctx); ok {
			if v := md.Get("if-match"); len(v) > 0 {
				etag = v[0]
			}
		}
	}
	etag = strings.TrimPrefix(strings.TrimSpace(etag), "W/")
	if etag == "" || etag == "*" {
		return 0, nil
	}
	rev, err := strconv.ParseInt(strings.Trim(etag, `"`), 10, 64)
	if err != nil || rev <= 0 {
		return 0, biz.ErrConflict
	}
	return rev, nil
}
