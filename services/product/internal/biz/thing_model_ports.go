package biz

import (
	"context"
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/protocol/tsl"
)

// 本文件定义物模型子领域（T3）的仓储与端口。

//go:generate mockgen -source=thing_model_ports.go -destination=mock/mock_thing_model.go -package=mock

// ThingModelRepo 是物模型草稿、版本与发布台账的仓储。全部方法只在 Transactor 的事务内工作；调用方先确认产品存在
// （写操作先以 FOR UPDATE 锁定产品行，D6），仓储不再检查产品是否已删除。读出的文档已核对 content_sha256，
// 不一致返回 INTERNAL（数据损坏）。
type ThingModelRepo interface {
	// GetDraft 读取产品的草稿；草稿缺失返回 INTERNAL（随产品创建，不应缺失）。
	GetDraft(ctx context.Context, tenantID, productID uuid.UUID) (*ThingModelDraft, error)
	// UpdateDraft 以 d 的 Doc 与 BaseVersion 覆盖草稿，条件为 revision 等于 d.Revision（不匹配返回 CONFLICT），
	// revision + 1，返回更新后的草稿。
	UpdateDraft(ctx context.Context, d *ThingModelDraft) (*ThingModelDraft, error)
	// GetLedger 读取发布台账；format 高于本副本支持的版本返回 UNAVAILABLE（第 5.5 节），台账损坏返回 INTERNAL。
	GetLedger(ctx context.Context, tenantID, productID uuid.UUID) (*tsl.Ledger, error)
	// SaveLedger 写入发布后的台账（条件为库中台账的版本等于 l.Version() − 1，不满足返回 INTERNAL）。
	SaveLedger(ctx context.Context, tenantID, productID uuid.UUID, l *tsl.Ledger) error
	// GetVersion 按版本记录 ID 读取版本（含文档）；不存在或不属于该产品返回 PRODUCT_TSL_VERSION_NOT_FOUND。
	GetVersion(ctx context.Context, tenantID, productID, id uuid.UUID) (*ThingModelVersion, error)
	// GetVersionByNumber 按版本号读取版本；withContent 为 false 时不读文档内容（只有摘要）。
	// 不存在返回 PRODUCT_TSL_VERSION_NOT_FOUND。
	GetVersionByNumber(ctx context.Context, tenantID, productID uuid.UUID, version int64, withContent bool,
	) (*ThingModelVersion, error)
	// ListVersions 按版本号降序、过滤与分页列出版本（不含文档内容）。
	ListVersions(ctx context.Context, tenantID, productID uuid.UUID, q listing.Query) ([]*ThingModelVersion, error)
	// InsertVersion 写入新版本，返回带创建时间与发布者的版本。
	InsertVersion(ctx context.Context, v *ThingModelVersion) (*ThingModelVersion, error)
	// SetThingModelVersion 把产品的最新物模型版本号更新为 version 并 revision + 1，返回更新后的产品。
	SetThingModelVersion(ctx context.Context, tenantID, productID uuid.UUID, version int64) (*Product, error)
}

// StorageSchemaSizer 返回发布台账对应的 tsl.published 存储 schema 的编码字节数（计入版本的 charged_bytes，D14）。
// 存储 schema 的转换在 service 层（设计第 16 节），与事件载荷使用同一转换。
type StorageSchemaSizer interface {
	StorageSchemaBytes(l *tsl.Ledger) int
}

// ThingModelMetrics 是物模型用例的业务指标（data.Metrics 实现）。
type ThingModelMetrics interface {
	// TSLPublished 记录一次发布的结果（PublishResult* 常量）。
	TSLPublished(result string)
	// TSLPublishDuration 记录发布事务耗时（含规划）。
	TSLPublishDuration(ctx context.Context, d time.Duration)
	// TSLRowBudget 记录发布后的累积行长占预算的比例。
	TSLRowBudget(ratio float64)
	// QuotaRejected 记录一次配额拒绝（版本数配额由用例判定）。
	QuotaRejected(quota string)
}
