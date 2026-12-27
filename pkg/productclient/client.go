// Package productclient 是下游服务读取 product 已发布配置与物模型的统一客户端（product 设计第 6.3、9.2、16 节，ADR-0033）：
//
//   - Client：product InternalService 客户端。调用前清除上游主体令牌，一律以本服务身份调用（服务令牌受众 iot-internal，
//     ADR-0027）；ResolveThingModel 超时 2s，其余 1s；
//   - Cache：进程内缓存。产品配置按 productKey 或（租户, 产品 ID）缓存并按 revision 判断新旧（失败触发的复核按产品限速、
//     权威 revision 回退时以权威结果为准、独立容量的负缓存、TTL 抖动、重连后标记待复核并限速后台刷新）；已发布物模型按
//     （租户, 产品, 版本）缓存规范文档字符串（按条目数与字节数限制，默认最坏约 256 MiB）；CompiledCache 按同一键缓存
//     调用方注入的编译结果（pkg 不依赖 protocol）；
//   - Broadcast：dom.product.product.changed 的 core 订阅广播（每个副本各收一份，MQ-19 第三项受控例外），基于 pkg/mq/broadcast，
//     组件名 product-broadcast，指标 iot_productclient_broadcast_*。
//
// 典型装配（省略错误处理）：
//
//	issuer, err := authn.NewPrincipalTokenIssuer(cfg.PrincipalToken, keys, clk, idgen.V7{}) // 受众 iot-internal
//	tokens, err := authn.NewServiceTokenSource(issuer, "processor", authn.DefaultServiceTokenRefreshBefore)
//	pc, err := productclient.Dial(cfg.Product, tokens)
//	a.OnStop("product", pc.Close)
//	opts := productclient.DefaultOptions()
//	opts.Clock, opts.Registerer = a.Clock(), a.Metrics()
//	cache, err := productclient.NewCache(pc, opts)
//	a.Add(cache) // 后台限速刷新待复核的条目
//	bc, err := productclient.NewBroadcast(conn, logger, cache, productclient.WithRegisterer(a.Metrics()))
//	a.Add(bc)
package productclient

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"google.golang.org/grpc"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/principal"
)

// 内部接口的调用超时（设计第 9.2 节）；调用方 ctx 的 deadline 更早时以它为准。
const (
	resolveTimeout    = time.Second
	thingModelTimeout = 2 * time.Second
)

// ErrDataCorrupted 表示单个产品的数据损坏，不计入 product 整体故障的熔断（ADR-0033）。
// 用 errors.Is 判断，来自服务端时仍保留 errorx 的错误码与元数据。
var ErrDataCorrupted = errors.New("productclient: 产品数据损坏")

func classify(err error) error {
	if err == nil || errors.Is(err, ErrDataCorrupted) {
		return err
	}
	if e := errorx.From(err); e.Code() == errorx.CodeInternal && e.Metadata()["cause"] == "data_corrupted" {
		return fmt.Errorf("%w: %w", ErrDataCorrupted, err)
	}
	return err
}

// Key 标识一个产品：ProductKey 非空时按 productKey 查找（connector、processor 只知道设备上报的 pk），
// 否则按（租户, 产品 ID）查找（device、command、data）。两种键分别缓存、分别记录已观测 revision。
type Key struct {
	ProductKey string
	TenantID   uuid.UUID
	ProductID  uuid.UUID
}

// ByProductKey 返回按 productKey 查找的键。
func ByProductKey(productKey string) Key { return Key{ProductKey: productKey} }

// ByID 返回按（租户, 产品 ID）查找的键。
func ByID(tenantID, productID uuid.UUID) Key { return Key{TenantID: tenantID, ProductID: productID} }

// validate 检查键恰好使用一种查找方式。
func (k Key) validate() error {
	byKey := k.ProductKey != ""
	byID := k.TenantID != uuid.Nil || k.ProductID != uuid.Nil
	switch {
	case byKey && byID:
		return errors.New("productclient: 键只能指定 productKey 或（租户, 产品 ID）之一")
	case byKey:
		return nil
	case k.TenantID == uuid.Nil || k.ProductID == uuid.Nil:
		return errors.New("productclient: 键须指定 productKey 或非零的（租户, 产品 ID）")
	default:
		return nil
	}
}

// String 返回键的文本形式（singleflight 的键）。
func (k Key) String() string {
	if k.ProductKey != "" {
		return "key:" + k.ProductKey
	}
	return "id:" + k.TenantID.String() + "/" + k.ProductID.String()
}

// Client 是 product InternalService 客户端，可并发使用。错误为 errorx 错误（grpcx 还原），例如产品不存在时
// errorx.ReasonOf(err) 为 PRODUCT_NOT_FOUND。
type Client struct {
	rpc  productv1.InternalServiceClient
	conn *grpc.ClientConn // Dial 创建时非 nil，由 Close 关闭
}

// Dial 连接 product。tokens 为本服务的服务身份令牌源（受众 iot-internal）。
func Dial(cfg grpcx.ClientConfig, tokens grpcx.TokenSource, opts ...grpc.DialOption) (*Client, error) {
	if tokens == nil {
		return nil, errors.New("productclient: 必须提供服务身份令牌源")
	}
	conn, err := grpcx.Dial(cfg, tokens, opts...)
	if err != nil {
		return nil, err
	}
	return &Client{rpc: productv1.NewInternalServiceClient(conn), conn: conn}, nil
}

// New 用已有连接创建客户端（连接须经 grpcx.Dial 创建并配置服务身份令牌源）；Close 不关闭该连接。
func New(conn grpc.ClientConnInterface) *Client {
	return &Client{rpc: productv1.NewInternalServiceClient(conn)}
}

// Close 关闭 Dial 创建的连接；签名与 app.OnStop 的清理函数一致。
func (c *Client) Close(context.Context) error {
	if c.conn == nil {
		return nil
	}
	if err := c.conn.Close(); err != nil {
		return fmt.Errorf("productclient: 关闭连接: %w", err)
	}
	return nil
}

// asService 清除上游主体令牌并设置超时：grpcx 出站时优先透传上游令牌，清除后改用服务身份令牌（ADR-0027）。
func asService(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(principal.WithToken(ctx, ""), timeout)
}

func productRef(tenantID, productID uuid.UUID) *productv1.ProductRef {
	return &productv1.ProductRef{TenantId: tenantID.String(), ProductId: productID.String()}
}

// ResolveProductConfig 返回产品的运行时配置（配置项已填充默认值，Topic 类与 revision 来自同一快照）。
func (c *Client) ResolveProductConfig(ctx context.Context, key Key) (*productv1.ProductConfig, error) {
	if err := key.validate(); err != nil {
		return nil, err
	}
	req := &productv1.ResolveProductConfigRequest{}
	if key.ProductKey != "" {
		req.Key = &productv1.ResolveProductConfigRequest_ProductKey{ProductKey: key.ProductKey}
	} else {
		req.Key = &productv1.ResolveProductConfigRequest_Product{Product: productRef(key.TenantID, key.ProductID)}
	}
	ctx, cancel := asService(ctx, resolveTimeout)
	defer cancel()
	cfg, err := c.rpc.ResolveProductConfig(ctx, req)
	return cfg, classify(err)
}

// ResolveThingModel 返回已发布物模型的规范文档；version 为 0 时取最新版本。
func (c *Client) ResolveThingModel(ctx context.Context, tenantID, productID uuid.UUID, version int64,
) (*productv1.ResolveThingModelResponse, error) {
	ctx, cancel := asService(ctx, thingModelTimeout)
	defer cancel()
	m, err := c.rpc.ResolveThingModel(ctx, &productv1.ResolveThingModelRequest{
		Product: productRef(tenantID, productID), Version: version,
	})
	return m, classify(err)
}

// ResolveProductScript 返回已发布版本的解析脚本。源码摘要由 script-runner 在编译前核对（product 设计第 6.9 节）。
func (c *Client) ResolveProductScript(ctx context.Context, tenantID, productID uuid.UUID, version int64,
) (*productv1.ProductScript, error) {
	if err := ByID(tenantID, productID).validate(); err != nil {
		return nil, err
	}
	if version <= 0 {
		return nil, errors.New("productclient: 脚本版本号必须大于 0")
	}
	ctx, cancel := asService(ctx, resolveTimeout)
	defer cancel()
	return c.rpc.ResolveProductScript(ctx, &productv1.ResolveProductScriptRequest{
		Product: productRef(tenantID, productID), Version: version,
	})
}

// ResolveStorageSchema 返回产品最新的累积存储 schema。data-writer 按版本在各副本缓存，
// 配置版本升高或遇到未知属性时刷新，写入结构不符的补偿路径强制回源（ADR-0033 约定 7）。
func (c *Client) ResolveStorageSchema(ctx context.Context, tenantID, productID uuid.UUID,
) (*productv1.StorageSchema, error) {
	ctx, cancel := asService(ctx, resolveTimeout)
	defer cancel()
	schema, err := c.rpc.ResolveStorageSchema(ctx, &productv1.ResolveStorageSchemaRequest{
		Product: productRef(tenantID, productID),
	})
	return schema, classify(err)
}

// VerifyProductSignature 校验一型一密动态注册的签名（密钥不离开 product，待签名串由 product 拼接，不缓存）。
func (c *Client) VerifyProductSignature(ctx context.Context, req *productv1.VerifyProductSignatureRequest,
) (*productv1.VerifyProductSignatureResponse, error) {
	ctx, cancel := asService(ctx, resolveTimeout)
	defer cancel()
	return c.rpc.VerifyProductSignature(ctx, req)
}
