package biz

import (
	"time"

	"github.com/google/uuid"

	"github.com/linxin2429/Starling/protocol/tsl"
)

// 物模型的领域类型（设计第 5.3～5.5、7.2、7.3 节）：每个产品一份草稿与不可变的已发布版本序列，发布台账（tsl.Ledger）
// 是兼容性与预算的唯一基准。用例见 thing_model_usecase.go，仓储与端口见 thing_model_ports.go。

// 物模型资源类型（审计 resource_type）。
const (
	ThingModelDraftResourceType   = "product.iot/ThingModelDraft"
	ThingModelVersionResourceType = "product.iot/ThingModelVersion"
)

// 物模型审计实体（subject audit.product.<entity>.<action>，D16）。
const (
	auditEntityDraft   = "thing_model_draft"
	auditEntityVersion = "thing_model_version"
)

// ThingModelDraftResourceName 返回草稿资源名 products/{product}/thingModelDraft。
func ThingModelDraftResourceName(productID uuid.UUID) string {
	return ProductResourceName(productID) + "/thingModelDraft"
}

// ThingModelVersionResourceName 返回版本资源名 products/{product}/thingModelVersions/{thing_model_version}。
func ThingModelVersionResourceName(productID, versionID uuid.UUID) string {
	return ProductResourceName(productID) + "/thingModelVersions/" + versionID.String()
}

// ThingModelDraft 是产品的物模型草稿（每产品一份，随产品创建）。Doc 为存储的规范字节；Model 与 Changed 由用例填充。
type ThingModelDraft struct {
	TenantID  uuid.UUID
	ProductID uuid.UUID
	Doc       ThingModelDoc
	// BaseVersion 为草稿最近一次基于的版本号：发布后为新版本号，回溯后为回溯的版本号，从未发布时为 0。
	BaseVersion int64
	// Revision 为草稿的乐观锁版本号（etag），更新、导入、回溯与发布都使它加 1。
	Revision  int64
	UpdatedAt time.Time
	UpdatedBy string

	// Model 为 Doc 解析后的物模型。
	Model *tsl.Model
	// Changed 表示草稿内容与最新已发布版本不同（从未发布时为 true）。
	Changed bool
}

// ThingModelVersion 是不可变的已发布物模型版本。列表结果不含文档内容（Doc.Content 为空、Model 为 nil）。
type ThingModelVersion struct {
	ID        uuid.UUID
	TenantID  uuid.UUID
	ProductID uuid.UUID
	// Version 为版本号，按产品从 1 递增。
	Version     int64
	Doc         ThingModelDoc
	Description string
	// RowBytes 与 ColumnCount 为发布后的累积行长（含 ts）与列数（含 ts 与标签）。
	RowBytes    int
	ColumnCount int
	// ChargedBytes 为计入租户 tsl_bytes 的字节：版本文档字节 + 该版本 tsl.published 存储 schema 的编码字节（D14）。
	ChargedBytes int64
	CreatedAt    time.Time
	CreatedBy    string

	// Model 为 Doc 解析后的物模型（只在读取单个版本时填充）。
	Model *tsl.Model
}

// ThingModelCheck 是草稿的发布试算结果（CheckThingModelDraft）。
type ThingModelCheck struct {
	// BaseVersion 为比较基准：最新已发布版本号（0 表示首次发布）。
	BaseVersion int64
	// Issues 为全部问题按路径排序后的前 tsl.MaxIssues 条；Truncated 表示还有更多。
	Issues    []tsl.Issue
	Truncated bool
	// RowBytes、ColumnCount 为发布后的累积行长与列数；结构校验不通过时为当前台账的值。
	RowBytes    int
	ColumnCount int
	// AddedColumns、WidenedColumns 为本次新增与加宽的列数。
	AddedColumns   int
	WidenedColumns int
	// ExtPropertyCount、LedgerBytes 为发布后的累积 prop_ext 属性数与台账字节数；结构校验不通过时为当前台账的值。
	ExtPropertyCount int
	LedgerBytes      int
	// Publishable 表示没有错误级问题且内容与最新版本不同（不含 etag、配额与发布频率检查）。
	Publishable bool
}

// ThingModelAudit 是物模型审计的前后值（D16）：service 层编码为 ThingModelAuditSummary（摘要、版本号、要素计数），
// 不记全文。
type ThingModelAudit struct {
	Model  *tsl.Model
	SHA256 string
	// Version 为草稿的 base_version 或版本号。
	Version int64
}

// iot_product_tsl_publishes_total 的 result 取值（设计第 15 节，与 data 层预先输出的标签一致）。
const (
	PublishResultPublished      = "published"
	PublishResultInvalid        = "invalid"
	PublishResultIncompatible   = "incompatible"
	PublishResultBudgetExceeded = "budget_exceeded"
	PublishResultWarningsNotAck = "warnings_not_acknowledged"
	PublishResultUnchanged      = "unchanged"
	PublishResultConflict       = "conflict"
	PublishResultQuotaExceeded  = "quota_exceeded"
)
