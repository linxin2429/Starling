package iamclient

import (
	"log/slog"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/protobuf/proto"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/mq/broadcast"
)

// Handler 处理一个 iam 广播 subject（见 broadcast.Handler）。
type Handler = broadcast.Handler

// BroadcastOption 定制 Broadcast。
type BroadcastOption = broadcast.Option

// Broadcast 是 iam 缓存失效广播的订阅组件（app.Component，ADR-0026）：基于 pkg/mq/broadcast，组件名 iam-broadcast，
// 指标 iot_iamclient_broadcast_messages_total 与 iot_iamclient_broadcast_resets_total。
type Broadcast = broadcast.Broadcast

// broadcastConfig 是 iam 广播组件的身份（组件名、指标子系统与帮助文本是已登记的契约，不得修改）。
var broadcastConfig = broadcast.Config{Name: "iam-broadcast", Subsystem: "iamclient", Description: "iam 缓存失效广播"}

// errIgnored 表示消息合法但无需处理（版本未变大、跳变超限等），计为 ignored。
var errIgnored = broadcast.ErrIgnored

// WithRegisterer 指定指标注册表（通常为 app.Metrics()）；不指定时不导出指标。
func WithRegisterer(reg prometheus.Registerer) BroadcastOption { return broadcast.WithRegisterer(reg) }

// NewBroadcast 创建 iam 广播订阅组件。
func NewBroadcast(conn *mq.Conn, logger *slog.Logger, handlers []Handler, opts ...BroadcastOption,
) (*Broadcast, error) {
	return broadcast.New(conn, logger, broadcastConfig, handlers, opts...)
}

// decodeDomainEvent 校验 ce-type 并解码 DomainEvent 及其载荷（见 broadcast.DecodeDomainEvent）。
func decodeDomainEvent(m *mq.Message, ceType string, payload proto.Message) (*eventv1.DomainEvent, error) {
	return broadcast.DecodeDomainEvent(m, ceType, payload)
}
