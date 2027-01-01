//go:build e2e

package e2e

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/productclient"
)

// product 经 apigw 的 REST e2e（product 设计第 17 节 e2e 行；P1 验收 G4「物模型发布、兼容性与行长预算检查」）：产品、Topic 类与
// 物模型的北向调用全部经 apigw，由新建测试租户的管理员（内置角色 tenant_admin 含 product 权限）发起；测试租户沿用 iam 用例的
// 「编码前缀 e2e- + 结束时停用」清理方式。
//
// 内部接口没有北向路由：测试以本地全栈中下游服务的内部令牌密钥（make env 生成的 keys/devicedev1.key、keys/datadev1.key，
// configs/product.yaml 已登记其公钥）按 device、data 的服务身份签发令牌，经 product 的 gRPC 端口调用（与 iam 用例以 iamdev1
// 签发平台管理员令牌的做法相同）。
//
// 物模型计算类操作按租户限流（每副本 2 次/秒、突发 10，设计 D14），限流在事务之前判定、没有副作用：这类请求只在得到
// RATE_LIMITED 时轮询重试（productCompute）。带 Idempotency-Key 的请求不重试（apigw 会把 429 作为确定性结果记录），放在
// 尚未消耗令牌的租户中执行。

const (
	// productWaterPump 是迁移内置并带标准模板的品类「水泵」（属性含 speed、runningHours）。
	productWaterPump = "categories/00000000-0000-7000-8100-000000000006"
	// productComputeWait 是物模型计算类请求等待限流放行的上限。
	productComputeWait = 30 * time.Second
	// productLargeProperties 与 productLargeDescription 构造响应体超过 apigw 幂等记录上限（max_response_bytes 64 KiB）的草稿。
	productLargeProperties  = 300
	productLargeDescription = 100
)

// tenantAPI 是带租户身份的网关客户端，跨服务用例复用登录会话。
type tenantAPI struct {
	g    *gateway
	auth map[string]string
	// 仅订阅种子租户的清理回调共用轮换后的会话，业务请求仍使用原始身份。
	cleanupSession *userSession
}

// call 发送请求，失败即终止测试。
func (p tenantAPI) call(t *testing.T, method, path string, body proto.Message) gwReply {
	t.Helper()
	return p.g.call(t, method, path, body, p.auth)
}

// compute 发送物模型计算类请求（草稿更新、导入、回溯、试算与发布）：只在 429 RATE_LIMITED 时轮询重试，返回第一个其他结果。
func (p tenantAPI) compute(t *testing.T, method, path string, body proto.Message) gwReply {
	t.Helper()
	var (
		last    gwReply
		lastErr error
	)
	if !assert.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(t.Context(), probeTimeout)
		defer cancel()
		last, lastErr = p.g.tryCall(ctx, method, path, body, p.auth)
		return lastErr == nil && (last.status != http.StatusTooManyRequests || last.body.Reason != errorx.ReasonRateLimited)
	}, productComputeWait, iamPollInterval, "%s %s 一直被限流", method, path) {
		t.Fatalf("最后一次：err=%v status=%d body=%s", lastErr, last.status, last.raw)
	}
	return last
}

// createProduct 创建产品。
func (p tenantAPI) createProduct(t *testing.T, product *productv1.Product) *productv1.Product {
	t.Helper()
	var out productv1.Product
	r := p.call(t, http.MethodPost, "/api/v1/products", product)
	r.decode(t, &out)
	assert.NotContains(t, r.raw, "productSecret", "Product 响应不含密钥")
	return &out
}

// draft 读取产品的物模型草稿。
func (p tenantAPI) draft(t *testing.T, product string) *productv1.ThingModelDraft {
	t.Helper()
	var out productv1.ThingModelDraft
	p.call(t, http.MethodGet, "/api/v1/"+product+"/thingModelDraft", nil).decode(t, &out)
	return &out
}

// updateDraft 整体替换草稿中的物模型。
func (p tenantAPI) updateDraft(t *testing.T, product string, model *productv1.ThingModel) gwReply {
	t.Helper()
	return p.compute(t, http.MethodPatch, "/api/v1/"+product+"/thingModelDraft?updateMask=thing_model",
		&productv1.ThingModelDraft{ThingModel: model})
}

// publish 发布草稿。
func (p tenantAPI) publish(t *testing.T, product string, req *productv1.PublishThingModelDraftRequest) gwReply {
	t.Helper()
	return p.compute(t, http.MethodPost, "/api/v1/"+product+"/thingModelDraft:publish", req)
}

// property 返回属性定义 id 在物模型中的下标。
func property(t *testing.T, m *productv1.ThingModel, id string) int {
	t.Helper()
	for i, p := range m.GetProperties() {
		if p.GetIdentifier() == id {
			return i
		}
	}
	t.Fatalf("物模型中没有属性 %s", id)
	return -1
}

// tenantAdmin 创建测试租户、等待它进入 apigw 的租户状态表，并完成租户管理员的首次登录。
func (g *gateway) tenantAdmin(t *testing.T) (e2eTenant, tenantAPI) {
	t.Helper()
	tn := g.newTenant(t)
	g.eventually(t, iamTenantWait, "/api/v1/users", gwWith(g.padm(t), map[string]string{"X-Tenant-Id": tn.id}),
		http.StatusOK, "")
	admin := g.firstLogin(t, tn.code, "admin")
	return tn, tenantAPI{g: g, auth: admin.auth()}
}

// backendTokens 以本地密钥签发指定服务的内部令牌，只用于本地全栈测试。
func backendTokens(t *testing.T, e map[string]string, kid, service string) grpcx.TokenSource {
	t.Helper()
	keyPEM, err := os.ReadFile(filepath.Join(e["KEYS_DIR"], kid+".key"))
	require.NoError(t, err, "读取 %s 的内部令牌私钥（make env 生成）", kid)
	ks, err := authn.NewKeySetFromConfig(authn.KeySetConfig{
		Active: kid, Keys: []authn.KeyConfig{{ID: kid, PrivateKey: string(keyPEM)}},
	})
	require.NoError(t, err)
	iss, err := authn.NewPrincipalTokenIssuer(authn.DefaultPrincipalTokenConfig(), ks, clock.Real(), idgen.V7{})
	require.NoError(t, err)
	tokens, err := authn.NewServiceTokenSource(iss, service, authn.DefaultServiceTokenRefreshBefore)
	require.NoError(t, err)
	return tokens
}

// internalClient 以本地全栈中 kid 的内部令牌私钥、按 service 的服务身份连接 product 的内部接口。
func internalClient(t *testing.T, e map[string]string, kid, service string) *productclient.Client {
	t.Helper()
	tokens := backendTokens(t, e, kid, service)
	c, err := productclient.Dial(grpcx.DefaultClientConfig("passthrough:///"+e["PRODUCT_GRPC_ADDR"]), tokens)
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	return c
}

// productRegisterSignature 按设备协议 §2.6 计算动态注册签名：HMAC-SHA256(productSecret, "register\n{pk}\n{dn}\n{et}\n{n}")。
func productRegisterSignature(secret string, req *productv1.VerifyProductSignatureRequest) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(strings.Join([]string{
		"register", req.GetProductKey(), req.GetDeviceName(), req.GetEt(),
		req.GetNonce(),
	}, "\n")))
	return hex.EncodeToString(mac.Sum(nil))
}

// TestProductOverGateway 经 apigw 走通 product 的 REST 场景（product 设计第 17 节 e2e 行）。子测试按顺序执行：
// 租户 A 用于产品、Topic 类、物模型发布与兼容性、行长预算、导入导出与复制、密钥与内部接口；租户 B 用于 BOLA 与大物模型
// 草稿的幂等重试（B 尚未消耗物模型限流的令牌，带 Idempotency-Key 的请求不会被限流）。
func TestProductOverGateway(t *testing.T) {
	g := newGateway(t)
	internal := requireEnv(t, "KEYS_DIR", "PRODUCT_GRPC_ADDR")
	a, pa := g.tenantAdmin(t)
	_, pb := g.tenantAdmin(t)

	var (
		product *productv1.Product
		v1, v2  productv1.ThingModelVersion
	)

	t.Run("建产品、Topic 类与物模型发布", func(t *testing.T) {
		product = pa.createProduct(t, &productv1.Product{
			DisplayName: "e2e 水泵", NodeType: productv1.NodeType_NODE_TYPE_DIRECT, Category: productWaterPump,
			Access: &productv1.AccessConfig{DynamicRegistration: &productv1.DynamicRegistration{
				Enabled: true, Mode: productv1.DynamicRegistration_MODE_AUTO_CREATE,
			}},
		})
		assert.Len(t, product.GetProductKey(), 11)
		assert.Equal(t, productv1.Product_STATE_DEVELOPING, product.GetState())

		var tc productv1.TopicClass
		pa.call(t, http.MethodPost, "/api/v1/"+product.GetName()+"/topicClasses", &productv1.TopicClass{
			Path: "cmd/+", Access: productv1.TopicClass_ACCESS_SUB, Description: "指令",
		}).decode(t, &tc)
		assert.Equal(t, "/"+product.GetProductKey()+"/${deviceName}/user/cmd/+", tc.GetTopic())

		draft := pa.draft(t, product.GetName())
		assert.True(t, draft.GetChanged(), "草稿取自品类模板")
		var check productv1.CheckThingModelDraftResponse
		pa.compute(t, http.MethodGet, "/api/v1/"+product.GetName()+"/thingModelDraft:check", nil).decode(t, &check)
		assert.True(t, check.GetPublishable(), "%v", check.GetIssues())
		assert.Empty(t, check.GetIssues())

		pa.publish(t, product.GetName(), &productv1.PublishThingModelDraftRequest{
			Etag: draft.GetEtag(), Description: "首发",
		}).decode(t, &v1)
		assert.Equal(t, int64(1), v1.GetVersion())
		assert.Equal(t, check.GetRowBytes(), v1.GetRowBytes())
		r := pa.publish(t, product.GetName(), &productv1.PublishThingModelDraftRequest{})
		assert.Equal(t, "PRODUCT_TSL_UNCHANGED", r.body.Reason, r.raw)
	})
	require.NotEmpty(t, v1.GetName(), "后续子测试依赖已发布的 v1")

	t.Run("兼容性：改类型被拒、收紧项需确认与回溯", func(t *testing.T) {
		draft := pa.draft(t, product.GetName())
		model := proto.Clone(draft.GetThingModel()).(*productv1.ThingModel)
		model.GetProperties()[property(t, model, "speed")].DataType = &productv1.DataType{
			Type: productv1.DataType_TYPE_DOUBLE,
		}
		var saved productv1.ThingModelDraft
		pa.updateDraft(t, product.GetName(), model).decode(t, &saved)
		assert.True(t, saved.GetChanged(), "草稿可以保存，发布时才判定兼容性")
		r := pa.publish(t, product.GetName(), &productv1.PublishThingModelDraftRequest{})
		assert.Equal(t, http.StatusBadRequest, r.status, r.raw)
		assert.Equal(t, "PRODUCT_TSL_INCOMPATIBLE", r.body.Reason, r.raw)
		assert.Contains(t, r.raw, "type_changed")

		// 回溯到 v1 后删除一个已发布的属性：收紧项须确认
		var reverted productv1.ThingModelDraft
		pa.compute(t, http.MethodPost, "/api/v1/"+product.GetName()+"/thingModelDraft:revert",
			&productv1.RevertThingModelDraftRequest{ThingModelVersion: v1.GetName()}).decode(t, &reverted)
		assert.False(t, reverted.GetChanged(), "回溯后草稿与 v1 相同")
		model = proto.Clone(reverted.GetThingModel()).(*productv1.ThingModel)
		hours := property(t, model, "runningHours")
		model.Properties = append(model.Properties[:hours], model.Properties[hours+1:]...)
		pa.updateDraft(t, product.GetName(), model).decode(t, &saved)
		r = pa.publish(t, product.GetName(), &productv1.PublishThingModelDraftRequest{})
		assert.Equal(t, "PRODUCT_TSL_WARNINGS_NOT_ACKNOWLEDGED", r.body.Reason, r.raw)
		pa.publish(t, product.GetName(), &productv1.PublishThingModelDraftRequest{
			AcknowledgeWarnings: true, Description: "废弃 runningHours",
		}).decode(t, &v2)
		assert.Equal(t, int64(2), v2.GetVersion())
		assert.Equal(t, v1.GetColumnCount(), v2.GetColumnCount(), "废弃的列保留")

		var versions productv1.ListThingModelVersionsResponse
		pa.call(t, http.MethodGet, "/api/v1/"+product.GetName()+"/thingModelVersions", nil).decode(t, &versions)
		require.Len(t, versions.GetThingModelVersions(), 2)
		assert.Equal(t, int64(2), versions.GetThingModelVersions()[0].GetVersion(), "按版本号降序")
	})

	t.Run("行长预算：试算与发布被拒", func(t *testing.T) {
		big := pa.createProduct(t, &productv1.Product{DisplayName: "e2e 超预算", NodeType: productv1.NodeType_NODE_TYPE_DIRECT})
		// TD-50 原例：50 个 text(1000) 与 20 个 double，行长 50268 ≥ 40960
		model := &productv1.ThingModel{}
		for i := range 50 {
			model.Properties = append(model.Properties, &productv1.PropertyDefinition{
				Identifier: fmt.Sprintf("t%d", i), DisplayName: "t", AccessMode: productv1.PropertyDefinition_ACCESS_MODE_READ_ONLY,
				DataType: &productv1.DataType{Type: productv1.DataType_TYPE_TEXT, Specs: &productv1.DataType_TextSpecs{
					TextSpecs: &productv1.TextSpecs{MaxLengthBytes: 1000},
				}},
			})
		}
		for i := range 20 {
			model.Properties = append(model.Properties, &productv1.PropertyDefinition{
				Identifier: fmt.Sprintf("d%d", i), DisplayName: "d", AccessMode: productv1.PropertyDefinition_ACCESS_MODE_READ_ONLY,
				DataType: &productv1.DataType{Type: productv1.DataType_TYPE_DOUBLE},
			})
		}
		pa.updateDraft(t, big.GetName(), model).decode(t, &productv1.ThingModelDraft{})
		var check productv1.CheckThingModelDraftResponse
		pa.compute(t, http.MethodGet, "/api/v1/"+big.GetName()+"/thingModelDraft:check", nil).decode(t, &check)
		assert.False(t, check.GetPublishable())
		assert.Equal(t, int32(50268), check.GetRowBytes())
		assert.Equal(t, int32(40960), check.GetRowBudgetBytes())
		require.NotEmpty(t, check.GetIssues())
		assert.Equal(t, "budget_exceeded", check.GetIssues()[0].GetRule())
		r := pa.publish(t, big.GetName(), &productv1.PublishThingModelDraftRequest{})
		assert.Equal(t, http.StatusBadRequest, r.status, r.raw)
		assert.Equal(t, "PRODUCT_TSL_BUDGET_EXCEEDED", r.body.Reason, r.raw)
	})

	t.Run("导出、导入与复制", func(t *testing.T) {
		var exported productv1.ExportThingModelVersionResponse
		pa.call(t, http.MethodGet, "/api/v1/"+v1.GetName()+":export", nil).decode(t, &exported)
		assert.Equal(t, v1.GetContentSha256(), exported.GetContentSha256())

		var copied productv1.Product
		pa.call(t, http.MethodPost, "/api/v1/"+product.GetName()+":copy",
			&productv1.CopyProductRequest{DisplayName: "e2e 水泵副本"}).decode(t, &copied)
		assert.NotEqual(t, product.GetProductKey(), copied.GetProductKey())
		assert.Zero(t, copied.GetThingModelVersion(), "复制只复制草稿，不复制版本")
		assert.True(t, proto.Equal(pa.draft(t, product.GetName()).GetThingModel(),
			pa.draft(t, copied.GetName()).GetThingModel()), "复制了源产品的草稿")
		var classes productv1.ListTopicClassesResponse
		pa.call(t, http.MethodGet, "/api/v1/"+copied.GetName()+"/topicClasses", nil).decode(t, &classes)
		assert.Len(t, classes.GetTopicClasses(), 1, "复制了 Topic 类")

		// 导出的 v1 导入副本的草稿：与 v1 的物模型相同；严格解析拒绝未知字段
		var imported productv1.ThingModelDraft
		pa.compute(t, http.MethodPost, "/api/v1/"+copied.GetName()+"/thingModelDraft:import",
			&productv1.ImportThingModelDraftRequest{Content: exported.GetContent()}).decode(t, &imported)
		var first productv1.ThingModelVersion
		pa.call(t, http.MethodGet, "/api/v1/"+v1.GetName(), nil).decode(t, &first)
		assert.True(t, proto.Equal(first.GetThingModel(), imported.GetThingModel()))
		r := pa.compute(t, http.MethodPost, "/api/v1/"+copied.GetName()+"/thingModelDraft:import",
			&productv1.ImportThingModelDraftRequest{Content: `{"schema":"starling.tsl/v1","x":1}`})
		assert.Equal(t, "PRODUCT_TSL_INVALID", r.body.Reason, r.raw)
	})

	t.Run("密钥与内部接口", func(t *testing.T) {
		// 只有本子测试依赖 v2，守卫放在这里：兼容性子测试失败时不影响其他子测试
		require.NotEmpty(t, v2.GetName(), "依赖兼容性子测试发布的 v2")
		device := internalClient(t, internal, "devicedev1", "device")
		data := internalClient(t, internal, "datadev1", "data")
		ctx := probeCtx(t)
		tenant := uuid.MustParse(a.id)
		pid := uuid.MustParse(strings.TrimPrefix(product.GetName(), "products/"))

		var revealed productv1.RevealProductSecretResponse
		pa.call(t, http.MethodPost, "/api/v1/"+product.GetName()+":revealSecret",
			&productv1.RevealProductSecretRequest{}).decode(t, &revealed)
		require.Len(t, revealed.GetProductSecret(), 32)
		req := &productv1.VerifyProductSignatureRequest{
			ProductKey: product.GetProductKey(), DeviceName: "pump-0001", Et: "1893456000", Nonce: "ZTJlLXByb2R1Y3Q",
		}
		req.Signature = productRegisterSignature(revealed.GetProductSecret(), req)
		res, err := device.VerifyProductSignature(ctx, req)
		require.NoError(t, err)
		assert.True(t, res.GetValid())
		assert.Equal(t, a.id, res.GetTenantId())

		// 重置后旧签名失效，新密钥的签名有效；查看得到新密钥
		var reset productv1.ResetProductSecretResponse
		pa.call(t, http.MethodPost, "/api/v1/"+product.GetName()+":resetSecret",
			&productv1.ResetProductSecretRequest{}).decode(t, &reset)
		assert.NotEqual(t, revealed.GetProductSecret(), reset.GetProductSecret())
		res, err = device.VerifyProductSignature(ctx, req)
		require.NoError(t, err)
		assert.False(t, res.GetValid(), "重置后的旧签名")
		req.Signature = productRegisterSignature(reset.GetProductSecret(), req)
		res, err = device.VerifyProductSignature(ctx, req)
		require.NoError(t, err)
		assert.True(t, res.GetValid())

		// 产品配置（含 Topic 类与物模型版本）、物模型规范文档与存储 schema；调用方白名单
		cfg, err := device.ResolveProductConfig(ctx, productclient.ByProductKey(product.GetProductKey()))
		require.NoError(t, err)
		assert.Equal(t, a.id, cfg.GetTenantId())
		assert.Equal(t, int64(2), cfg.GetThingModelVersion())
		assert.Len(t, cfg.GetTopicClasses(), 1)
		m, err := data.ResolveThingModel(ctx, tenant, pid, 0)
		require.NoError(t, err)
		assert.Equal(t, int64(2), m.GetVersion())
		assert.Equal(t, v2.GetContentSha256(), m.GetContentSha256())
		schema, err := data.ResolveStorageSchema(ctx, tenant, pid)
		require.NoError(t, err)
		assert.Equal(t, v2.GetRowBytes(), schema.GetRowBytes())
		_, err = device.ResolveStorageSchema(ctx, tenant, pid)
		assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err), "device 不能读存储 schema")
		_, err = data.VerifyProductSignature(ctx, req)
		assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err), "签名校验只授予 device")
		_, err = data.ResolveProductConfig(ctx, productclient.ByID(uuid.New(), pid))
		assert.Equal(t, "PRODUCT_NOT_FOUND", errorx.ReasonOf(err), "租户与产品不匹配")
	})

	t.Run("BOLA", func(t *testing.T) {
		for _, c := range []struct {
			method, path string
			body         proto.Message
		}{
			{http.MethodGet, "/api/v1/" + product.GetName(), nil},
			{http.MethodGet, "/api/v1/" + product.GetName() + "/thingModelDraft", nil},
			{http.MethodGet, "/api/v1/" + v1.GetName(), nil},
			{http.MethodPost, "/api/v1/" + product.GetName() + ":revealSecret", &productv1.RevealProductSecretRequest{}},
			{http.MethodDelete, "/api/v1/" + product.GetName(), nil},
		} {
			r := pb.call(t, c.method, c.path, c.body)
			assert.Equal(t, http.StatusNotFound, r.status, "%s %s：%s", c.method, c.path, r.raw)
		}
		var list productv1.ListProductsResponse
		pb.call(t, http.MethodGet, "/api/v1/products", nil).decode(t, &list)
		assert.Empty(t, list.GetProducts(), "他租户的产品不在列表中")
	})

	t.Run("大物模型草稿：同键重试 409 后经 GetThingModelDraft 确认", func(t *testing.T) {
		large := pb.createProduct(t, &productv1.Product{DisplayName: "e2e 大物模型", NodeType: productv1.NodeType_NODE_TYPE_DIRECT})
		model := &productv1.ThingModel{}
		for i := range productLargeProperties {
			model.Properties = append(model.Properties, &productv1.PropertyDefinition{
				Identifier: fmt.Sprintf("p%03d", i), DisplayName: fmt.Sprintf("属性 %03d", i),
				Description: strings.Repeat("说", productLargeDescription),
				AccessMode:  productv1.PropertyDefinition_ACCESS_MODE_READ_ONLY,
				DataType:    &productv1.DataType{Type: productv1.DataType_TYPE_DOUBLE},
			})
		}
		path := "/api/v1/" + large.GetName() + "/thingModelDraft?updateMask=thing_model"
		h := gwWith(pb.auth, map[string]string{"Idempotency-Key": "e2e-large-" + idgen.NewString()})
		body := &productv1.ThingModelDraft{ThingModel: model}
		first := g.call(t, http.MethodPatch, path, body, h)
		var saved productv1.ThingModelDraft
		first.decode(t, &saved)
		require.Greater(t, len(first.raw), 64<<10, "响应体须超过 apigw 幂等记录的 max_response_bytes")

		// 同键重试：首次结果已完成但不可回放
		retry := g.call(t, http.MethodPatch, path, body, h)
		assert.Equal(t, http.StatusConflict, retry.status, retry.raw)
		assert.Equal(t, errorx.ReasonConflict, retry.body.Reason)
		assert.Contains(t, retry.raw, "completed_not_replayable")

		// 客户端按 etag 与内容确认写入已生效
		got := pb.draft(t, large.GetName())
		assert.Equal(t, saved.GetEtag(), got.GetEtag())
		assert.Len(t, got.GetThingModel().GetProperties(), productLargeProperties)
	})
}

// publishScript 保存并发布指定产品的解析脚本，返回版本摘要。
func (p tenantAPI) publishScript(t *testing.T, product, source string) *productv1.ScriptVersion {
	t.Helper()
	path := "/api/v1/" + product + "/scriptDraft"
	var draft productv1.ScriptDraft
	p.compute(t, http.MethodPatch, path+"?updateMask=source", &productv1.ScriptDraft{Source: source}).decode(t, &draft)
	var version productv1.ScriptVersion
	p.compute(t, http.MethodPost, path+":publish", &productv1.PublishScriptDraftRequest{Etag: draft.GetEtag()}).decode(t, &version)
	assert.Equal(t, draft.GetSourceSha256(), version.GetSourceSha256())
	assert.Empty(t, version.GetSource())
	return &version
}
