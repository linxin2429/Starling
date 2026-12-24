package biz

import (
	"time"

	"github.com/google/uuid"
)

// 产品的领域模型（设计第 5.1、5.2、7.1 节）。配置项、默认值与跨字段规则见 product_config.go，用例见 product_usecase.go。

// ProductResourceType 是产品的资源类型（审计 resource_type）。
const ProductResourceType = "product.iot/Product"

// ProductResourceName 返回产品资源名 products/{id}。
func ProductResourceName(id uuid.UUID) string { return "products/" + id.String() }

// CopySourceField 是复制产品审计（copied）changed_fields 中标明复制来源的前缀，后接源产品资源名。
const CopySourceField = "source:"

// NodeType 是节点类型（取值即 product.node_type 列的存储值）；创建后不可修改。
type NodeType string

// 节点类型。
const (
	NodeDirect    NodeType = "direct"
	NodeGateway   NodeType = "gateway"
	NodeSubDevice NodeType = "sub_device"
	NodeEdge      NodeType = "edge"
	NodeVideo     NodeType = "video"
)

// DataFormat 是数据格式（取值即 product.data_format 列的存储值）；创建后不可修改，未提供时取 DataFormatAlinkJSON。
type DataFormat string

// 数据格式。
const (
	DataFormatAlinkJSON DataFormat = "alink_json"
	DataFormatRaw       DataFormat = "raw"
)

// ProductState 是产品状态（第 7.1 节；取值即 product.state 列的存储值）。
type ProductState string

// 产品状态。
const (
	ProductDeveloping ProductState = "developing"
	ProductPublished  ProductState = "published"
)

// Product 是租户内的产品。密钥不在领域对象中：密文只经 ProductRepo 的密钥方法读写，明文只出现在重置与查看的返回值中（D2）。
type Product struct {
	ID         uuid.UUID
	TenantID   uuid.UUID
	ProductKey string
	// ProductSettings 为可更新的字段：显示名、描述、接入配置与运行配置。
	ProductSettings
	// CategoryID 为所属品类；uuid.Nil 表示未指定。
	CategoryID uuid.UUID
	NodeType   NodeType
	DataFormat DataFormat
	State      ProductState
	// ThingModelVersion 为最新已发布的物模型版本号；0 表示尚未发布。
	ThingModelVersion int64
	// ScriptVersion 为最新已发布脚本版本号，0 表示从未发布。
	ScriptVersion int64
	// PublishTime 为最近一次发布产品的时间；开发中为 nil。
	PublishTime *time.Time
	// Revision 为乐观锁版本号（etag），也是 product.changed 的 revision。
	Revision  int64
	CreatedAt time.Time
	UpdatedAt time.Time
	CreatedBy string
	UpdatedBy string
}

// ProductSettings 是产品可更新的字段（UpdateProduct 的掩码按叶子作用于它，第 9.1 节）。
type ProductSettings struct {
	DisplayName string
	Description string
	Access      AccessConfig
	Runtime     RuntimeConfig
}

// SealedSecret 是信封加密后的 productSecret（密文与所用的 DEK 版本）。
type SealedSecret struct {
	Cipher     []byte
	KeyVersion uint32
}

// ThingModelDoc 是规范 TSL 文档：写入方 tsl.Model.Marshal 产出的字节（原样存储）与其 SHA-256（第 5.5 节）。
type ThingModelDoc struct {
	Content []byte
	SHA256  string
}
