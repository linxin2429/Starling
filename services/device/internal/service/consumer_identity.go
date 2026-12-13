package service

import (
	"context"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/device/internal/biz"
)

// systemContext 把消费者 ctx 中的主体换为 device 自身的服务主体（ID 为服务名、租户取已校验的消息租户）。pkg/mq 注入的主体
// ID 为 system:<svc>，经 authz.CreatedBy 会再加一次前缀；替换后消费者写入的 created_by / updated_by 为 system:device
// （第 8.2 节），与领域事件、审计的操作者 SystemActor(device) 一致。
func systemContext(ctx context.Context, tenantID uuid.UUID) context.Context {
	return principal.WithPrincipal(ctx, &principal.Principal{
		Type: principal.TypeService, ID: biz.ServiceName, Name: biz.ServiceName, TenantID: tenantID.String(),
	})
}
