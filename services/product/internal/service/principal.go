package service

import (
	"context"
	"strings"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
)

// Caller 是经 grpcx 认证的调用方：主体与其租户（代租户时为目标租户；租户只来自主体，第 14 节）。
type Caller struct {
	Principal *principal.Principal
	TenantID  uuid.UUID
}

// CallerFrom 返回对外方法的调用方；主体缺失或租户非法时返回错误。服务主体的令牌不带租户，不能调用对外方法。
func CallerFrom(ctx context.Context) (Caller, error) {
	p, ok := principal.From(ctx)
	if !ok {
		return Caller{}, errorx.Unauthenticated(errorx.ReasonUnauthenticated, "缺少调用主体")
	}
	tid, err := uuid.Parse(p.TenantID)
	if err != nil || tid == uuid.Nil {
		return Caller{}, errorx.PermissionDenied(errorx.ReasonPermissionDenied, "调用主体缺少租户上下文")
	}
	return Caller{Principal: p, TenantID: tid}, nil
}

// ParseID 解析 UUID；格式非法时按「不存在」处理（与 BOLA 的 NOT_FOUND 一致，不泄露格式信息）。
func ParseID(s string, notFound *errorx.Error) (uuid.UUID, error) {
	id, err := uuid.Parse(s)
	if err != nil || id == uuid.Nil {
		return uuid.Nil, notFound
	}
	return id, nil
}

// ParseName 解析资源名 <collection>/<id>（如 products/{product}、categories/{category}），返回 ID；
// 集合不符或 ID 非法时返回 notFound。
func ParseName(name, collection string, notFound *errorx.Error) (uuid.UUID, error) {
	id, ok := strings.CutPrefix(name, collection+"/")
	if !ok || strings.Contains(id, "/") {
		return uuid.Nil, notFound
	}
	return ParseID(id, notFound)
}

// ParseChildName 解析子资源名 <parent>/<pid>/<child>/<cid>（如 products/{product}/topicClasses/{topic_class}），
// 返回父资源与子资源的 ID 段；子资源 ID 不要求是 UUID（物模型版本号为整数），由调用方解析。
// 格式不符时返回 notFound。
func ParseChildName(name, parent, child string, notFound *errorx.Error) (uuid.UUID, string, error) {
	parts := strings.Split(name, "/")
	if len(parts) != 4 || parts[0] != parent || parts[2] != child || parts[3] == "" {
		return uuid.Nil, "", notFound
	}
	pid, err := ParseID(parts[1], notFound)
	if err != nil {
		return uuid.Nil, "", err
	}
	return pid, parts[3], nil
}
