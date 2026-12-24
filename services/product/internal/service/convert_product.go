package service

import (
	"math"
	"slices"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

// productCollection 是产品资源名的集合段。
const productCollection = "products"

// productUpdatableFields 是 UpdateProduct 可更新的顶层字段（node_type、data_format、category 创建后不可修改）。
var productUpdatableFields = []string{"display_name", "description", "access", "runtime"}

// productMaskExpand 是省略 update_mask 时按叶子展开的消息字段（第 9.1 节）。
var productMaskExpand = []string{"access", "runtime", "access.dynamic_registration"}

// productFilterFields 是 ListProducts 可过滤的字段。
var productFilterFields = map[string]listing.FilterField{
	"product_key":  {},
	"display_name": {Prefix: true},
	"node_type":    {},
	"data_format":  {},
	"state":        {},
	"category":     {},
}

// productOrderFields 是 ListProducts 可排序的字段。
var productOrderFields = []string{"create_time", "display_name"}

// 节点类型与数据格式的 proto 枚举 ↔ 领域取值。
var (
	nodeTypes = map[productv1.NodeType]biz.NodeType{
		productv1.NodeType_NODE_TYPE_DIRECT: biz.NodeDirect, productv1.NodeType_NODE_TYPE_GATEWAY: biz.NodeGateway,
		productv1.NodeType_NODE_TYPE_SUB_DEVICE: biz.NodeSubDevice, productv1.NodeType_NODE_TYPE_EDGE: biz.NodeEdge,
		productv1.NodeType_NODE_TYPE_VIDEO: biz.NodeVideo,
	}
	dataFormats = map[productv1.DataFormat]biz.DataFormat{
		productv1.DataFormat_DATA_FORMAT_ALINK_JSON: biz.DataFormatAlinkJSON,
		productv1.DataFormat_DATA_FORMAT_RAW:        biz.DataFormatRaw,
	}
	productStates = map[biz.ProductState]productv1.Product_State{
		biz.ProductDeveloping: productv1.Product_STATE_DEVELOPING,
		biz.ProductPublished:  productv1.Product_STATE_PUBLISHED,
	}
)

// enumKey 返回 m 中取值为 v 的键（找不到时为零值）。
func enumKey[K, V comparable](m map[K]V, v V) K {
	for k, mv := range m {
		if mv == v {
			return k
		}
	}
	var zero K
	return zero
}

// productParseName 解析产品资源名；非法时按「不存在」处理（BOLA）。
func productParseName(name string) (uuid.UUID, error) {
	return aip.ParseName(name, productCollection, biz.ErrProductNotFound)
}

// ProductName 返回产品资源名 products/{id}。
func ProductName(id uuid.UUID) string { return biz.ProductResourceName(id) }

// productToProto 把产品转换为 API 表示（不含密钥，D2）。
func productToProto(p *biz.Product) *productv1.Product {
	out := &productv1.Product{
		Name: ProductName(p.ID), ProductKey: p.ProductKey, DisplayName: p.DisplayName, Description: p.Description,
		NodeType: enumKey(nodeTypes, p.NodeType), DataFormat: enumKey(dataFormats, p.DataFormat),
		State: productStates[p.State], Access: accessToProto(p.Access), Runtime: runtimeToProto(p.Runtime),
		ThingModelVersion: p.ThingModelVersion, ScriptVersion: p.ScriptVersion,
		CreateTime: timestamppb.New(p.CreatedAt),
		UpdateTime: timestamppb.New(p.UpdatedAt), Etag: aip.Etag(p.Revision),
	}
	if p.CategoryID != uuid.Nil {
		out.Category = CategoryName(p.CategoryID)
	}
	if p.PublishTime != nil {
		out.PublishTime = timestamppb.New(*p.PublishTime)
	}
	return out
}

// RegisterProductAudit 注册产品审计值（*biz.Product）的编码。
func RegisterProductAudit(c *aip.Codec) {
	aip.Register(c, func(v *biz.Product) (proto.Message, error) { return productToProto(v), nil })
}

func accessToProto(a biz.AccessConfig) *productv1.AccessConfig {
	types := make([]productv1.AuthType, len(a.AuthTypes))
	for i, t := range a.AuthTypes {
		types[i] = productv1.AuthType(t)
	}
	return &productv1.AccessConfig{
		AuthTypes: types,
		DynamicRegistration: &productv1.DynamicRegistration{
			Enabled: a.DynamicRegistration.Enabled,
			Mode:    productv1.DynamicRegistration_Mode(a.DynamicRegistration.Mode),
		},
		JitpEnabled: a.JITPEnabled, TokenTtl: durationpb.New(a.TokenTTL),
		PasswordMaxTtl: durationpb.New(a.PasswordMaxTTL),
	}
}

func runtimeToProto(c biz.RuntimeConfig) *productv1.RuntimeConfig {
	return &productv1.RuntimeConfig{
		HeartbeatInterval: durationpb.New(c.HeartbeatInterval), OfflineDebounce: durationpb.New(c.OfflineDebounce),
		ValidationMode: productv1.RuntimeConfig_ValidationMode(c.ValidationMode),
		LateThreshold:  durationpb.New(c.LateThreshold), DeviceLogEnabled: c.DeviceLogEnabled,
		DebugEnabled: c.DebugEnabled, NumericIdCompat: c.NumericIDCompat, BoolAsInt: c.BoolAsInt,
		OfflineQueuePolicy: productv1.RuntimeConfig_OfflineQueuePolicy(c.OfflineQueuePolicy),
	}
}

// settingsFromProto 把请求中的产品字段转换为领域取值：未设置的 Duration 为 biz.DurationUnset，枚举 UNSPECIFIED 为 0，
// 由 biz 补齐默认值（显式掩码中未设置的叶子因此恢复默认值）。
func settingsFromProto(p *productv1.Product) biz.ProductSettings {
	a, r := p.GetAccess(), p.GetRuntime()
	types := make([]biz.AuthType, 0, len(a.GetAuthTypes()))
	for _, t := range a.GetAuthTypes() {
		types = append(types, biz.AuthType(t))
	}
	return biz.ProductSettings{
		DisplayName: p.GetDisplayName(), Description: p.GetDescription(),
		Access: biz.AccessConfig{
			AuthTypes: types,
			DynamicRegistration: biz.DynamicRegistration{
				Enabled: a.GetDynamicRegistration().GetEnabled(),
				Mode:    biz.RegistrationMode(a.GetDynamicRegistration().GetMode()),
			},
			JITPEnabled: a.GetJitpEnabled(), TokenTTL: requestDuration(a.GetTokenTtl()),
			PasswordMaxTTL: requestDuration(a.GetPasswordMaxTtl()),
		},
		Runtime: biz.RuntimeConfig{
			HeartbeatInterval: requestDuration(r.GetHeartbeatInterval()),
			OfflineDebounce:   requestDuration(r.GetOfflineDebounce()),
			ValidationMode:    biz.ValidationMode(r.GetValidationMode()),
			LateThreshold:     requestDuration(r.GetLateThreshold()),
			DeviceLogEnabled:  r.GetDeviceLogEnabled(), DebugEnabled: r.GetDebugEnabled(),
			NumericIDCompat: r.GetNumericIdCompat(), BoolAsInt: r.GetBoolAsInt(),
			OfflineQueuePolicy: biz.OfflineQueuePolicy(r.GetOfflineQueuePolicy()),
		},
	}
}

// requestDuration 返回请求中的 Duration；未设置时为 biz.DurationUnset。
func requestDuration(d *durationpb.Duration) time.Duration {
	if d == nil {
		return biz.DurationUnset
	}
	return d.AsDuration()
}

// productCreateFromProto 把 CreateProductRequest 转换为用例输入。
func productCreateFromProto(tenantID uuid.UUID, p *productv1.Product) (biz.CreateProductInput, error) {
	in := biz.CreateProductInput{
		TenantID: tenantID, Settings: settingsFromProto(p), NodeType: nodeTypes[p.GetNodeType()],
		DataFormat: dataFormats[p.GetDataFormat()],
	}
	if c := p.GetCategory(); c != "" {
		id, err := aip.ParseName(c, categoryCollection, biz.InvalidField("product.category", "须为品类资源名"))
		if err != nil {
			return biz.CreateProductInput{}, err
		}
		in.CategoryID = id
	}
	return in, nil
}

// productUpdateFields 计算 UpdateProduct 要修改的叶子：显式掩码按白名单规范化后展开（消息字段整体替换），
// 省略掩码时只取请求中非零的叶子（ResolveLeafMask）。
func productUpdateFields(req *productv1.UpdateProductRequest) ([]string, error) {
	paths, err := aip.ResolveLeafMask(req.GetUpdateMask(), req.GetProduct(), productMaskExpand,
		productUpdatableFields...)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, p := range paths {
		leaves := biz.SettingLeaves(p)
		if len(leaves) == 0 {
			return nil, biz.InvalidField("update_mask", "不支持更新字段 "+p)
		}
		out = append(out, leaves...)
	}
	slices.Sort(out)
	return slices.Compact(out), nil
}

// productFilterFromProto 解析产品列表的过滤条件：category 的取值为品类资源名，转换为品类 ID。
func productFilterFromProto(filter string) ([]listing.FilterCondition, error) {
	conds, err := listing.ParseFilter(filter, productFilterFields)
	if err != nil {
		return nil, err
	}
	for i := range conds {
		if conds[i].Field != "category" {
			continue
		}
		id, err := aip.ParseName(conds[i].Value, categoryCollection, biz.InvalidField("filter", "category 须为品类资源名"))
		if err != nil {
			return nil, err
		}
		conds[i].Value = id.String()
	}
	return conds, nil
}

// totalSize 把总数转换为 int32（超出时取上限）。
func totalSize(n int64) int32 {
	if n > math.MaxInt32 {
		return math.MaxInt32
	}
	return int32(n) //nolint:gosec // 已按上限截断
}
