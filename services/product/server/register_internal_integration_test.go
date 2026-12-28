//go:build integration

package server

import (
	"context"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/services/product/internal/biz"
	"github.com/linxin2429/Starling/services/product/internal/testutil"
)

// signerTokens 以下游服务的身份签发服务令牌（grpcx.TokenSource），模拟下游经 pkg/productclient 调用。
type signerTokens struct {
	t      *testing.T
	signer *testutil.Signer
}

func (s signerTokens) Token(context.Context) (string, error) {
	return s.signer.Token(s.t, &principal.Principal{Type: principal.TypeService, ID: s.signer.Verifier.Service}), nil
}

// downstream 返回以 signer 的服务身份调用 product 的 productclient 客户端。
func (f *flowEnv) downstream(t *testing.T, signer *testutil.Signer) *productclient.Client {
	t.Helper()
	c, err := productclient.Dial(grpcx.DefaultClientConfig(f.handle.GRPCAddr()), signerTokens{t: t, signer: signer})
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	return c
}

func productIDOf(t *testing.T, p *productv1.Product) uuid.UUID {
	t.Helper()
	return uuid.MustParse(strings.TrimPrefix(p.GetName(), "products/"))
}

// TestInternalServiceFlow 经 gRPC（pkg/productclient）走通内部接口：ProductConfig 的配置项已填充默认值（G3）、含 Topic 类且
// revision 与产品 etag 一致；物模型与存储 schema 在发布前后的结果，存储 schema 与 tsl.published 载荷相同；按租户隔离；
// 缓存经真实接口回源；内部调用按调用方计数。
func TestInternalServiceFlow(t *testing.T) {
	f := newFlowEnv(t)
	tcs := productv1.NewTopicClassServiceClient(f.conn)
	tms := productv1.NewThingModelServiceClient(f.conn)
	device, data := f.downstream(t, f.device), f.downstream(t, f.data)
	tenant := idgen.New()
	owner := f.user(t, tenant)
	ctx := t.Context()

	product, err := f.products.CreateProduct(owner, &productv1.CreateProductRequest{Product: &productv1.Product{
		DisplayName: "1 号泵", NodeType: productv1.NodeType_NODE_TYPE_DIRECT, Category: seedWaterPump,
	}})
	require.NoError(t, err)
	pid := productIDOf(t, product)
	_, err = tcs.CreateTopicClass(owner, &productv1.CreateTopicClassRequest{
		Parent: product.GetName(), TopicClass: &productv1.TopicClass{Path: "cmd/+", Access: productv1.TopicClass_ACCESS_SUB},
	})
	require.NoError(t, err)
	product, err = f.products.GetProduct(owner, &productv1.GetProductRequest{Name: product.GetName()})
	require.NoError(t, err)

	// G3：ProductConfig 的配置项已填充默认值；按 productKey 与按（租户, 产品 ID）结果相同
	cfg, err := device.ResolveProductConfig(ctx, productclient.ByProductKey(product.GetProductKey()))
	require.NoError(t, err)
	assert.Equal(t, tenant.String(), cfg.GetTenantId())
	assert.Equal(t, pid.String(), cfg.GetProductId())
	assert.Equal(t, productv1.Product_STATE_DEVELOPING, cfg.GetState())
	assert.Equal(t, productv1.NodeType_NODE_TYPE_DIRECT, cfg.GetNodeType())
	assert.Equal(t, productv1.DataFormat_DATA_FORMAT_ALINK_JSON, cfg.GetDataFormat())
	assert.True(t, proto.Equal(&productv1.AccessConfig{
		AuthTypes:           []productv1.AuthType{productv1.AuthType_AUTH_TYPE_DEVICE_SECRET},
		DynamicRegistration: &productv1.DynamicRegistration{Mode: productv1.DynamicRegistration_MODE_PRE_REGISTERED},
		TokenTtl:            durationpb.New(24 * time.Hour), PasswordMaxTtl: durationpb.New(30 * 24 * time.Hour),
	}, cfg.GetAccess()), "接入配置默认值：%v", cfg.GetAccess())
	assert.True(t, proto.Equal(&productv1.RuntimeConfig{
		HeartbeatInterval: durationpb.New(300 * time.Second), OfflineDebounce: durationpb.New(5 * time.Second),
		ValidationMode: productv1.RuntimeConfig_VALIDATION_MODE_STRICT, LateThreshold: durationpb.New(time.Hour),
		OfflineQueuePolicy: productv1.RuntimeConfig_OFFLINE_QUEUE_POLICY_DROP_OLDEST,
	}, cfg.GetRuntime()), "运行配置默认值：%v", cfg.GetRuntime())
	require.Len(t, cfg.GetTopicClasses(), 1)
	assert.Equal(t, "/"+product.GetProductKey()+"/${deviceName}/user/cmd/+", cfg.GetTopicClasses()[0].GetTopic())
	assert.Equal(t, product.GetEtag(), `"`+strconv.FormatInt(cfg.GetRevision(), 10)+`"`, "revision 即产品 etag")
	assert.Zero(t, cfg.GetThingModelVersion())
	byID, err := data.ResolveProductConfig(ctx, productclient.ByID(tenant, pid))
	require.NoError(t, err)
	assert.True(t, proto.Equal(cfg, byID))

	// 发布物模型之前
	_, err = data.ResolveThingModel(ctx, tenant, pid, 0)
	assert.Equal(t, "PRODUCT_TSL_NOT_PUBLISHED", errorx.ReasonOf(err))
	_, err = data.ResolveStorageSchema(ctx, tenant, pid)
	assert.Equal(t, "PRODUCT_TSL_NOT_PUBLISHED", errorx.ReasonOf(err))

	v1, err := tms.PublishThingModelDraft(owner, &productv1.PublishThingModelDraftRequest{
		Name: product.GetName() + "/thingModelDraft",
	})
	require.NoError(t, err)
	exported, err := tms.ExportThingModelVersion(owner, &productv1.ExportThingModelVersionRequest{Name: v1.GetName()})
	require.NoError(t, err)
	for _, version := range []int64{0, 1} {
		m, err := data.ResolveThingModel(ctx, tenant, pid, version)
		require.NoError(t, err)
		assert.Equal(t, int64(1), m.GetVersion())
		assert.Equal(t, exported.GetContent(), m.GetContent(), "原样返回存储的规范字节")
		assert.Equal(t, v1.GetContentSha256(), m.GetContentSha256())
		assert.Equal(t, v1.GetCreateTime().AsTime(), m.GetPublishTime().AsTime())
	}
	_, err = data.ResolveThingModel(ctx, tenant, pid, 2)
	assert.Equal(t, "PRODUCT_TSL_VERSION_NOT_FOUND", errorx.ReasonOf(err))
	assert.Equal(t, map[string]string{"product_id": pid.String(), "version": "2"}, errorx.From(err).Metadata())

	schema, err := data.ResolveStorageSchema(ctx, tenant, pid)
	require.NoError(t, err)
	assert.Equal(t, int64(1), schema.GetVersion())
	assert.Len(t, schema.GetColumns(), 7)
	var payload []byte
	f.scalar(t, &payload, "SELECT payload FROM mq_outbox WHERE subject = 'dom.product.tsl.published' AND tenant_id = $1",
		tenant)
	var ev eventv1.DomainEvent
	require.NoError(t, proto.Unmarshal(payload, &ev))
	var published productv1.TslPublishedPayload
	require.NoError(t, ev.GetPayload().UnmarshalTo(&published))
	assert.True(t, proto.Equal(published.GetStorageSchema(), schema), "与 tsl.published 的载荷相同")

	// 发布后 ProductConfig 的物模型版本与 revision 前进；按租户隔离：他租户的（租户, 产品 ID）不存在
	cfg2, err := device.ResolveProductConfig(ctx, productclient.ByProductKey(product.GetProductKey()))
	require.NoError(t, err)
	assert.Equal(t, int64(1), cfg2.GetThingModelVersion())
	assert.Greater(t, cfg2.GetRevision(), cfg.GetRevision())
	checkPinnedConsumers(t, f, tenant, pid, cfg2)
	other := idgen.New()
	_, err = data.ResolveProductConfig(ctx, productclient.ByID(other, pid))
	assert.Equal(t, "PRODUCT_NOT_FOUND", errorx.ReasonOf(err))
	_, err = data.ResolveThingModel(ctx, other, pid, 0)
	assert.Equal(t, "PRODUCT_NOT_FOUND", errorx.ReasonOf(err))
	_, err = data.ResolveStorageSchema(ctx, other, pid)
	assert.Equal(t, "PRODUCT_NOT_FOUND", errorx.ReasonOf(err))
	_, err = device.ResolveProductConfig(ctx, productclient.ByProductKey("ZZZZZZZZZZZ"))
	assert.Equal(t, "PRODUCT_NOT_FOUND", errorx.ReasonOf(err))
	// 白名单：device 不能读物模型
	_, err = device.ResolveThingModel(ctx, tenant, pid, 0)
	assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))

	// 缓存经真实接口回源（物模型按版本缓存）
	opts := productclient.DefaultOptions()
	opts.Clock = clock.Real()
	cache, err := productclient.NewCache(data, opts)
	require.NoError(t, err)
	cached, err := cache.Config(ctx, productclient.ByProductKey(product.GetProductKey()))
	require.NoError(t, err)
	assert.True(t, proto.Equal(cfg2, cached))
	m, err := cache.ThingModel(ctx, tenant, pid, cached.GetThingModelVersion())
	require.NoError(t, err)
	assert.Equal(t, exported.GetContent(), m.GetContent())

	// 内部调用按调用方计数
	_, body := f.adminGet(t, "/metrics")
	assert.Contains(t, body, `iot_product_internal_calls_total{caller="device",`+
		`method="/iot.product.v1.InternalService/ResolveThingModel",result="denied"} 1`)
	assert.Contains(t, body, `iot_product_internal_calls_total{caller="data",`+
		`method="/iot.product.v1.InternalService/ResolveStorageSchema",result="allowed"} 3`)
}

// TestVerifyProductSignatureFlow 经 gRPC 走通动态注册签名校验：签名正确且开启动态注册时有效；签名错误、productKey 不存在、
// 产品已删除一律 valid=false；未开启动态注册返回 PRODUCT_DYNAMIC_REGISTRATION_DISABLED；重置密钥后旧签名失效（G2）。
func TestVerifyProductSignatureFlow(t *testing.T) {
	f := newFlowEnv(t)
	device := f.downstream(t, f.device)
	tenant := idgen.New()
	owner := f.user(t, tenant)
	ctx := t.Context()

	product, err := f.products.CreateProduct(owner, &productv1.CreateProductRequest{Product: &productv1.Product{
		DisplayName: "注册", NodeType: productv1.NodeType_NODE_TYPE_DIRECT,
		Access: &productv1.AccessConfig{DynamicRegistration: &productv1.DynamicRegistration{
			Enabled: true, Mode: productv1.DynamicRegistration_MODE_AUTO_CREATE,
		}},
	}})
	require.NoError(t, err)
	pid := productIDOf(t, product)
	revealed, err := f.products.RevealProductSecret(owner, &productv1.RevealProductSecretRequest{Name: product.GetName()})
	require.NoError(t, err)
	in := biz.SignatureInput{
		ProductKey: product.GetProductKey(), DeviceName: "dev-0002", ET: "1893456000", Nonce: "Qm9vdHN0cmFw0001",
	}
	verify := func(productKey, sign string) (*productv1.VerifyProductSignatureResponse, error) {
		return device.VerifyProductSignature(ctx, &productv1.VerifyProductSignatureRequest{
			ProductKey: productKey, DeviceName: in.DeviceName, Et: in.ET, Nonce: in.Nonce, Signature: sign,
		})
	}
	oldSign := biz.RegisterSignature(revealed.GetProductSecret(), in)
	res, err := verify(product.GetProductKey(), oldSign)
	require.NoError(t, err)
	assert.True(t, proto.Equal(&productv1.VerifyProductSignatureResponse{
		Valid: true, TenantId: tenant.String(), ProductId: pid.String(), Revision: 1,
		DynamicRegistration: &productv1.DynamicRegistration{
			Enabled: true, Mode: productv1.DynamicRegistration_MODE_AUTO_CREATE,
		},
	}, res), "%v", res)

	invalid := func(productKey, sign, msg string) {
		t.Helper()
		res, err := verify(productKey, sign)
		require.NoError(t, err, msg)
		assert.True(t, proto.Equal(&productv1.VerifyProductSignatureResponse{}, res), msg)
	}
	invalid(product.GetProductKey(), strings.Repeat("0", 64), "签名错误")
	invalid("ZZZZZZZZZZZ", oldSign, "productKey 不存在")
	_, err = verify(product.GetProductKey(), strings.ToUpper(oldSign))
	assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), "大写十六进制由 protovalidate 拒绝")

	// G2：重置后旧签名返回 valid=false，新签名有效
	reset, err := f.products.ResetProductSecret(owner, &productv1.ResetProductSecretRequest{Name: product.GetName()})
	require.NoError(t, err)
	invalid(product.GetProductKey(), oldSign, "重置后的旧签名")
	newSign := biz.RegisterSignature(reset.GetProductSecret(), in)
	res, err = verify(product.GetProductKey(), newSign)
	require.NoError(t, err)
	assert.True(t, res.GetValid())
	assert.Equal(t, int64(2), res.GetRevision())

	// 关闭动态注册：签名正确也返回 PRODUCT_DYNAMIC_REGISTRATION_DISABLED
	_, err = f.products.UpdateProduct(owner, &productv1.UpdateProductRequest{
		Product:    &productv1.Product{Name: product.GetName()},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"access.dynamic_registration.enabled"}},
	})
	require.NoError(t, err)
	_, err = verify(product.GetProductKey(), newSign)
	assert.Equal(t, "PRODUCT_DYNAMIC_REGISTRATION_DISABLED", errorx.ReasonOf(err))

	// 删除产品后视为不存在
	_, err = f.products.DeleteProduct(owner, &productv1.DeleteProductRequest{Name: product.GetName()})
	require.NoError(t, err)
	invalid(product.GetProductKey(), newSign, "产品已删除")
	_, err = device.ResolveProductConfig(ctx, productclient.ByProductKey(product.GetProductKey()))
	assert.Equal(t, "PRODUCT_NOT_FOUND", errorx.ReasonOf(err))

	_, body := f.adminGet(t, "/metrics")
	for _, want := range []string{
		`iot_product_signature_verifications_total{result="valid"} 2`,
		`iot_product_signature_verifications_total{result="invalid"} 4`,
		`iot_product_signature_verifications_total{result="disabled"} 1`,
	} {
		assert.Contains(t, body, want)
	}
}

// latencyEnv 为 1 时运行 TestInternalLatency。
const latencyEnv = "IOT_PRODUCT_LATENCY"

// TestInternalLatency 测量内部接口经 gRPC 的单实例延迟（G6：设计目标 P99 < 20ms，P5 压测确认）：依次调用 n 次，
// 输出 P50 / P99 / 最大值。只记录、不对墙钟断言（结果记入改动记录）；只在需要测量时运行，不随 make test-integration 执行。
func TestInternalLatency(t *testing.T) {
	if os.Getenv(latencyEnv) != "1" {
		t.Skipf("设置 %s=1 运行延迟测量（不带 -race）", latencyEnv)
	}
	f := newFlowEnv(t)
	device, data := f.downstream(t, f.device), f.downstream(t, f.data)
	tenant := idgen.New()
	owner := f.user(t, tenant)
	ctx := t.Context()
	product, err := f.products.CreateProduct(owner, &productv1.CreateProductRequest{Product: &productv1.Product{
		DisplayName: "基准", NodeType: productv1.NodeType_NODE_TYPE_DIRECT, Category: seedWaterPump,
		Access: &productv1.AccessConfig{DynamicRegistration: &productv1.DynamicRegistration{Enabled: true}},
	}})
	require.NoError(t, err)
	pid := productIDOf(t, product)
	tcs := productv1.NewTopicClassServiceClient(f.conn)
	for _, path := range []string{"a", "b", "c", "d", "e"} {
		_, err := tcs.CreateTopicClass(owner, &productv1.CreateTopicClassRequest{
			Parent: product.GetName(), TopicClass: &productv1.TopicClass{Path: path, Access: productv1.TopicClass_ACCESS_PUB},
		})
		require.NoError(t, err)
	}
	_, err = productv1.NewThingModelServiceClient(f.conn).PublishThingModelDraft(owner,
		&productv1.PublishThingModelDraftRequest{Name: product.GetName() + "/thingModelDraft"})
	require.NoError(t, err)
	revealed, err := f.products.RevealProductSecret(owner, &productv1.RevealProductSecretRequest{Name: product.GetName()})
	require.NoError(t, err)
	sign := biz.RegisterSignature(revealed.GetProductSecret(), biz.SignatureInput{
		ProductKey: product.GetProductKey(), DeviceName: "dev-0001", ET: "1893456000", Nonce: "nonce-0001",
	})

	const n = 500
	calls := []struct {
		name string
		call func() error
	}{
		{"ResolveProductConfig（productKey）", func() error {
			_, err := device.ResolveProductConfig(ctx, productclient.ByProductKey(product.GetProductKey()))
			return err
		}},
		{"ResolveProductConfig（租户 + 产品 ID）", func() error {
			_, err := data.ResolveProductConfig(ctx, productclient.ByID(tenant, pid))
			return err
		}},
		{"ResolveThingModel", func() error {
			_, err := data.ResolveThingModel(ctx, tenant, pid, 0)
			return err
		}},
		{"ResolveStorageSchema", func() error {
			_, err := data.ResolveStorageSchema(ctx, tenant, pid)
			return err
		}},
		{"VerifyProductSignature", func() error {
			_, err := device.VerifyProductSignature(ctx, &productv1.VerifyProductSignatureRequest{
				ProductKey: product.GetProductKey(), DeviceName: "dev-0001", Et: "1893456000", Nonce: "nonce-0001",
				Signature: sign,
			})
			return err
		}},
	}
	for _, c := range calls {
		samples := make([]time.Duration, 0, n)
		for range n {
			start := time.Now()
			require.NoError(t, c.call())
			samples = append(samples, time.Since(start))
		}
		slices.Sort(samples)
		t.Logf("%s：n=%d P50=%s P99=%s max=%s", c.name, n, samples[n/2], samples[n*99/100], samples[n-1])
	}
}

// TestInternalCorruptedProduct 在真实事务和 gRPC 错误转换后验证，单产品损坏与依赖失败的处理不能混淆。
func TestInternalCorruptedProduct(t *testing.T) {
	f := newFlowEnv(t)
	client := f.downstream(t, f.data)
	tms := productv1.NewThingModelServiceClient(f.conn)
	tests := []struct {
		name, modify string
		which        []string
	}{
		{"路由与产品不符", "UPDATE product SET product_key = 'mismatch' WHERE id = $1", []string{"config"}},
		{"接入配置", `UPDATE product SET access_config = '{"authTypes":false}' WHERE id = $1`, nil},
		{"运行配置", `UPDATE product SET runtime_config = '{"offlineDebounce":[]}' WHERE id = $1`, nil},
		{"物模型摘要", "UPDATE product_tsl_version SET content = '{}' WHERE product_id = $1", []string{"model"}},
		{"台账缺失", "DELETE FROM product_tsl_ledger WHERE product_id = $1", []string{"schema"}},
		{"台账解码", `UPDATE product_tsl_ledger SET ledger = '{"version":"?"}' WHERE product_id = $1`, []string{"schema"}},
		{"台账记录不符", "UPDATE product_tsl_ledger SET version = 2 WHERE product_id = $1", []string{"schema"}},
		{"产品版本不符", "UPDATE product SET thing_model_version = 2 WHERE id = $1", []string{"schema"}},
		{"枚举值", "UPDATE product SET data_format = 'invalid' WHERE id = $1", nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			tenant := idgen.New()
			owner := f.user(t, tenant)
			p, err := f.products.CreateProduct(owner, &productv1.CreateProductRequest{Product: &productv1.Product{
				DisplayName: "测试产品", NodeType: productv1.NodeType_NODE_TYPE_DIRECT, Category: seedWaterPump,
			}})
			require.NoError(t, err)
			pid := productIDOf(t, p)
			_, err = tms.PublishThingModelDraft(owner, &productv1.PublishThingModelDraftRequest{
				Name: p.GetName() + "/thingModelDraft",
			})
			require.NoError(t, err)
			if tc.name == "枚举值" {
				_, err = f.admin.Exec(ctx, "ALTER TABLE product DROP CONSTRAINT ck_product_data_format")
				require.NoError(t, err)
			}
			_, err = f.admin.Exec(ctx, tc.modify, pid)
			require.NoError(t, err)
			_, configErr := client.ResolveProductConfig(ctx, productclient.ByProductKey(p.GetProductKey()))
			_, modelErr := client.ResolveThingModel(ctx, tenant, pid, 1)
			_, schemaErr := client.ResolveStorageSchema(ctx, tenant, pid)
			for rpc, got := range map[string]error{"config": configErr, "model": modelErr, "schema": schemaErr} {
				if tc.which != nil && !slices.Contains(tc.which, rpc) {
					assert.NoError(t, got, rpc)
					continue
				}
				require.Error(t, got, rpc)
				assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(got), rpc)
				assert.Equal(t, "data_corrupted", errorx.From(got).Metadata()["cause"], rpc)
				assert.Equal(t, pid.String(), errorx.From(got).Metadata()["product_id"], rpc)
			}
		})
	}

	// 让表暂时不可读，验证数据库层失败不带单产品损坏标记。
	_, err := f.admin.Exec(t.Context(), "ALTER TABLE product RENAME TO unavailable_product")
	require.NoError(t, err)
	_, err = client.ResolveProductConfig(t.Context(), productclient.ByID(idgen.New(), idgen.New()))
	require.Error(t, err)
	assert.NotContains(t, errorx.From(err).Metadata(), "cause")
}

func checkPinnedConsumers(t *testing.T, f *flowEnv, tenant, pid uuid.UUID, want *productv1.ProductConfig) {
	t.Helper()
	checked := 0
	for _, signer := range f.otherCallers {
		name := signer.Verifier.Service
		if name != "rule" && name != "alarm" {
			continue
		}
		caller := f.downstream(t, signer)
		cfg, err := caller.ResolveProductConfig(t.Context(), productclient.ByID(tenant, pid))
		require.NoError(t, err)
		assert.True(t, proto.Equal(want, cfg))
		m, err := caller.ResolveThingModel(t.Context(), tenant, pid, cfg.GetThingModelVersion())
		require.NoError(t, err)
		assert.NotEmpty(t, m.GetContentSha256())
		_, err = caller.ResolveThingModel(t.Context(), tenant, pid, 0)
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
		_, err = caller.ResolveProductConfig(t.Context(), productclient.ByProductKey(want.GetProductKey()))
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
		_, err = caller.ResolveStorageSchema(t.Context(), tenant, pid)
		assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))
		_, err = caller.ResolveProductScript(t.Context(), tenant, pid, 1)
		assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))
		checked++
	}
	require.Equal(t, 2, checked)
}
