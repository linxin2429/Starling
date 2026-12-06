package biz

import (
	"context"

	"github.com/google/uuid"
)

// 本文件定义 Topic 类子领域（T4）的仓储与端口。

//go:generate mockgen -source=topic_class_ports.go -destination=mock/mock_topic_class.go -package=mock

// TopicClassRepo 是 Topic 类的仓储。全部方法只在 Transactor 的事务内工作；调用方先确认产品存在（写操作先以 FOR UPDATE
// 锁定产品行，D6），仓储不再检查产品是否已删除。全部查询以「租户 + 产品」限定：不属于该产品的 Topic 类视为不存在。
type TopicClassRepo interface {
	// GetTopicClass 读取 Topic 类；不存在或不属于该产品返回 TOPIC_CLASS_NOT_FOUND。
	GetTopicClass(ctx context.Context, tenantID, productID, id uuid.UUID) (*TopicClass, error)
	// ListTopicClasses 按 path 升序列出产品的全部 Topic 类（数量受 MaxTopicClassesPerProduct 约束）。
	ListTopicClasses(ctx context.Context, tenantID, productID uuid.UUID) ([]*TopicClass, error)
	// CountTopicClasses 统计产品的 Topic 类数。
	CountTopicClasses(ctx context.Context, tenantID, productID uuid.UUID) (int, error)
	// InsertTopicClass 写入新 Topic 类，返回带时间与操作者的 Topic 类；产品内 path 重复返回 TOPIC_CLASS_PATH_DUPLICATED。
	InsertTopicClass(ctx context.Context, c *TopicClass) (*TopicClass, error)
	// UpdateTopicClass 写入 c 的可变字段（access、描述），条件为 revision 等于 c.Revision（不匹配返回 CONFLICT），
	// revision + 1，返回更新后的 Topic 类。
	UpdateTopicClass(ctx context.Context, c *TopicClass) (*TopicClass, error)
	// DeleteTopicClass 物理删除 Topic 类；不存在返回 TOPIC_CLASS_NOT_FOUND。
	DeleteTopicClass(ctx context.Context, tenantID, productID, id uuid.UUID) error
	// TouchProduct 使产品 revision + 1（Topic 类属于下游可见的产品配置，第 10 节），返回更新后的产品。
	TouchProduct(ctx context.Context, tenantID, productID uuid.UUID) (*Product, error)
}

// TopicClassMetrics 是 Topic 类用例的业务指标（data.Metrics 实现）。
type TopicClassMetrics interface {
	// QuotaRejected 记录一次配额拒绝（每产品 Topic 类数由用例判定）。
	QuotaRejected(quota string)
}
