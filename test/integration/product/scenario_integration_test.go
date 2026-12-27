//go:build integration

package product

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/productclient"
)

const (
	// waterPump 是迁移内置并带标准模板的品类「水泵」。
	waterPump = "categories/00000000-0000-7000-8100-000000000006"
	// effectWait 是事件经 outbox 发布并被订阅方处理的等待上限（outbox 目标 P99 < 5 秒，设计第 13 节）。
	effectWait   = 15 * time.Second
	pollInterval = 100 * time.Millisecond
)

func reasonOf(err error) string { return errorx.ReasonOf(grpcx.FromError(err)) }

// TestProductScenario 经 gRPC 走通 product 的服务级场景（设计第 17 节）：以品类模板建产品与 Topic 类 → 编辑并发布物模型 →
// 下游以服务身份读取产品配置、物模型与存储 schema → tsl.published 事件载荷与 ResolveStorageSchema 相同 → 产品缓存经广播
// 失效（TTL 5 分钟内即看到新的 revision 与物模型版本）→ 动态注册签名校验与调用方白名单。
func TestProductScenario(t *testing.T) {
	s := startStack(t)
	ctx := t.Context()
	tenant := idgen.New()
	owner := s.user(t, tenant)
	products, tms := s.products(), s.thingModels()

	product, err := products.CreateProduct(owner, &productv1.CreateProductRequest{Product: &productv1.Product{
		DisplayName: "场景水泵", NodeType: productv1.NodeType_NODE_TYPE_DIRECT, Category: waterPump,
		Access: &productv1.AccessConfig{DynamicRegistration: &productv1.DynamicRegistration{
			Enabled: true, Mode: productv1.DynamicRegistration_MODE_AUTO_CREATE,
		}},
	}})
	require.NoError(t, err)
	pid := uuid.MustParse(strings.TrimPrefix(product.GetName(), "products/"))
	_, err = s.topicClasses().CreateTopicClass(owner, &productv1.CreateTopicClassRequest{
		Parent: product.GetName(), TopicClass: &productv1.TopicClass{Path: "cmd/+", Access: productv1.TopicClass_ACCESS_SUB},
	})
	require.NoError(t, err)

	// 发布前：下游读不到物模型
	_, err = s.data.ResolveThingModel(ctx, tenant, pid, 0)
	assert.Equal(t, "PRODUCT_TSL_NOT_PUBLISHED", errorx.ReasonOf(err))

	// 编辑草稿（在品类模板上增加一个属性）并发布 v1
	draftName := product.GetName() + "/thingModelDraft"
	draft, err := tms.GetThingModelDraft(owner, &productv1.GetThingModelDraftRequest{Name: draftName})
	require.NoError(t, err)
	model := proto.Clone(draft.GetThingModel()).(*productv1.ThingModel)
	model.Properties = append(model.Properties, doubleProperty("inletPressure"))
	draft, err = tms.UpdateThingModelDraft(owner, &productv1.UpdateThingModelDraftRequest{
		ThingModelDraft: &productv1.ThingModelDraft{Name: draftName, ThingModel: model, Etag: draft.GetEtag()},
		UpdateMask:      &fieldmaskpb.FieldMask{Paths: []string{"thing_model"}},
	})
	require.NoError(t, err)
	v1, err := tms.PublishThingModelDraft(owner, &productv1.PublishThingModelDraftRequest{
		Name: draftName, Etag: draft.GetEtag(), Description: "首发",
	})
	require.NoError(t, err)
	require.Equal(t, int64(1), v1.GetVersion())

	// 内部接口：配置（含 Topic 类、物模型版本）、物模型规范文档与存储 schema
	cfg, err := s.device.ResolveProductConfig(ctx, productclient.ByProductKey(product.GetProductKey()))
	require.NoError(t, err)
	assert.Equal(t, tenant.String(), cfg.GetTenantId())
	assert.Equal(t, productv1.DataFormat_DATA_FORMAT_ALINK_JSON, cfg.GetDataFormat())
	assert.Equal(t, int64(1), cfg.GetThingModelVersion())
	assert.Zero(t, cfg.GetScriptVersion())
	require.Len(t, cfg.GetTopicClasses(), 1)
	assert.False(t, cfg.GetTopicClasses()[0].GetScriptEnabled())
	assert.Equal(t, "/"+product.GetProductKey()+"/${deviceName}/user/cmd/+", cfg.GetTopicClasses()[0].GetTopic())
	exported, err := tms.ExportThingModelVersion(owner, &productv1.ExportThingModelVersionRequest{Name: v1.GetName()})
	require.NoError(t, err)
	m, err := s.data.ResolveThingModel(ctx, tenant, pid, 0)
	require.NoError(t, err)
	assert.Equal(t, int64(1), m.GetVersion())
	assert.Equal(t, exported.GetContent(), m.GetContent())
	assert.Equal(t, v1.GetContentSha256(), m.GetContentSha256())
	schema, err := s.data.ResolveStorageSchema(ctx, tenant, pid)
	require.NoError(t, err)
	assert.Equal(t, int64(1), schema.GetVersion())
	assert.Equal(t, v1.GetRowBytes(), schema.GetRowBytes())

	// tsl.published 经 outbox 到达 DOMAIN，载荷中的累积存储 schema 与 ResolveStorageSchema 相同（data 建表的两个入口一致）
	published := awaitTslPublished(t, s, pid, 1)
	assert.Equal(t, product.GetProductKey(), published.GetProductKey())
	assert.Equal(t, v1.GetContentSha256(), published.GetContentSha256())
	assert.True(t, proto.Equal(schema, published.GetStorageSchema()), "事件载荷：%v\n回源：%v",
		published.GetStorageSchema(), schema)

	// 产品缓存：首次回源后命中；之后的写操作经 dom.product.product.changed 广播失效（TTL 为 5 分钟，秒级看到新值即为广播生效）。
	// 广播订阅在后台建立，以无害的描述更新反复产生事件，直到缓存看到最新的 revision。
	key := productclient.ByProductKey(product.GetProductKey())
	_, err = s.cache.Config(ctx, key)
	require.NoError(t, err)
	var (
		probe   int
		lastErr error
	)
	if !assert.Eventually(t, func() bool {
		probe++
		want, err := touchProduct(owner, products, product.GetName(), probe)
		if err != nil {
			lastErr = err
			return false
		}
		got, err := s.cache.Config(ctx, key)
		if err != nil {
			lastErr = err
			return false
		}
		lastErr = fmt.Errorf("缓存 revision %d，产品 revision %d", got.GetRevision(), want)
		return got.GetRevision() == want
	}, effectWait, 500*time.Millisecond, "产品缓存未经广播失效") {
		t.Fatalf("最后一次：%v", lastErr)
	}

	// 发布 v2：广播使缓存看到新的物模型版本，按版本缓存的物模型回源到 v2
	model = proto.Clone(model).(*productv1.ThingModel)
	model.Properties = append(model.Properties, doubleProperty("vibration"))
	_, err = tms.UpdateThingModelDraft(owner, &productv1.UpdateThingModelDraftRequest{
		ThingModelDraft: &productv1.ThingModelDraft{Name: draftName, ThingModel: model},
		UpdateMask:      &fieldmaskpb.FieldMask{Paths: []string{"thing_model"}},
	})
	require.NoError(t, err)
	v2, err := tms.PublishThingModelDraft(owner, &productv1.PublishThingModelDraftRequest{Name: draftName})
	require.NoError(t, err)
	require.Equal(t, int64(2), v2.GetVersion())
	require.Eventually(t, func() bool {
		got, err := s.cache.Config(ctx, key)
		return err == nil && got.GetThingModelVersion() == 2
	}, effectWait, pollInterval, "产品缓存未看到物模型 v2")
	m, err = s.cache.ThingModel(ctx, tenant, pid, 2)
	require.NoError(t, err)
	assert.Equal(t, v2.GetContentSha256(), m.GetContentSha256())
	published = awaitTslPublished(t, s, pid, 2)
	assert.Len(t, published.GetStorageSchema().GetColumns(), len(schema.GetColumns())+1, "v2 新增一列")
	assert.Positive(t, counter(t, s, "iot_productclient_broadcast_messages_total", map[string]string{"result": "applied"}),
		"广播按 revision 失效了缓存条目")
	assert.Zero(t, counter(t, s, "iot_productclient_revision_regressions_total", nil))

	// 动态注册签名校验：只有 device 可以调用；重置密钥后旧签名失效
	revealed, err := products.RevealProductSecret(owner, &productv1.RevealProductSecretRequest{Name: product.GetName()})
	require.NoError(t, err)
	req := &productv1.VerifyProductSignatureRequest{
		ProductKey: product.GetProductKey(), DeviceName: "pump-0001", Et: "1893456000", Nonce: "c2NlbmFyaW8wMDAx",
	}
	req.Signature = registerSignature(revealed.GetProductSecret(), req)
	res, err := s.device.VerifyProductSignature(ctx, req)
	require.NoError(t, err)
	assert.True(t, res.GetValid())
	assert.Equal(t, pid.String(), res.GetProductId())
	_, err = s.data.VerifyProductSignature(ctx, req)
	assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err), "签名校验只授予 device")
	_, err = s.device.ResolveStorageSchema(ctx, tenant, pid)
	assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err), "device 不能读存储 schema")
	_, err = products.ResetProductSecret(owner, &productv1.ResetProductSecretRequest{Name: product.GetName()})
	require.NoError(t, err)
	res, err = s.device.VerifyProductSignature(ctx, req)
	require.NoError(t, err)
	assert.False(t, res.GetValid(), "重置后的旧签名")

	// 他租户的用户看不到该产品（BOLA）
	_, err = products.GetProduct(s.user(t, idgen.New()), &productv1.GetProductRequest{Name: product.GetName()})
	assert.Equal(t, "PRODUCT_NOT_FOUND", reasonOf(err))
}

// doubleProperty 返回只读的 double 属性定义。
func doubleProperty(id string) *productv1.PropertyDefinition {
	return &productv1.PropertyDefinition{
		Identifier: id, DisplayName: id, AccessMode: productv1.PropertyDefinition_ACCESS_MODE_READ_ONLY,
		DataType: &productv1.DataType{Type: productv1.DataType_TYPE_DOUBLE},
	}
}

// touchProduct 以第 n 次的描述更新产品（产生一次 product.changed），返回更新后的 revision（etag 的数值）。
func touchProduct(ctx context.Context, products productv1.ProductServiceClient, name string, n int) (int64, error) {
	p, err := products.UpdateProduct(ctx, &productv1.UpdateProductRequest{
		Product:    &productv1.Product{Name: name, Description: fmt.Sprintf("广播探测 %d", n)},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"description"}},
	})
	if err != nil {
		return 0, fmt.Errorf("更新产品描述: %w", err)
	}
	rev, err := strconv.ParseInt(strings.Trim(p.GetEtag(), `"`), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("解析 etag %q: %w", p.GetEtag(), err)
	}
	return rev, nil
}

// awaitTslPublished 在 DOMAIN 上以有序消费者读取 dom.product.tsl.published，等待产品 pid 的第 version 版事件并返回载荷。
func awaitTslPublished(t *testing.T, s *stack, pid uuid.UUID, version int64) *productv1.TslPublishedPayload {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), effectWait)
	defer cancel()
	js := s.nats.JetStream()
	c, err := js.OrderedConsumer(ctx, mq.StreamDomain, jetstream.OrderedConsumerConfig{
		FilterSubjects: []string{"dom.product.tsl.published"},
	})
	require.NoError(t, err)
	for {
		msg, err := c.Next(jetstream.FetchContext(ctx))
		if ctx.Err() != nil || errors.Is(err, jetstream.ErrNoMessages) {
			t.Fatalf("%s 内没有收到产品 %s 第 %d 版的 tsl.published（%v）", effectWait, pid, version, err)
		}
		require.NoError(t, err)
		var ev eventv1.DomainEvent
		require.NoError(t, proto.Unmarshal(msg.Data(), &ev))
		var p productv1.TslPublishedPayload
		require.NoError(t, ev.GetPayload().UnmarshalTo(&p))
		if ev.GetAggregateId() == pid.String() && p.GetVersion() == version {
			assert.Equal(t, "product_tsl", ev.GetAggregateType())
			assert.Equal(t, version, ev.GetAggregateVersion())
			return &p
		}
	}
}

// counter 返回下游缓存与广播组件注册表中计数器 name 在匹配 labels 的样本上的和。
func counter(t *testing.T, s *stack, name string, labels map[string]string) float64 {
	t.Helper()
	families, err := s.metrics.Gather()
	require.NoError(t, err)
	var sum float64
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
		for _, m := range f.GetMetric() {
			matched := 0
			for _, lp := range m.GetLabel() {
				if v, ok := labels[lp.GetName()]; ok && v == lp.GetValue() {
					matched++
				}
			}
			if matched == len(labels) {
				sum += m.GetCounter().GetValue()
			}
		}
	}
	return sum
}

// registerSignature 按设备协议 §2.6 计算动态注册签名：HMAC-SHA256(productSecret, "register\n{pk}\n{dn}\n{et}\n{n}")。
func registerSignature(secret string, req *productv1.VerifyProductSignatureRequest) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(strings.Join([]string{
		"register", req.GetProductKey(), req.GetDeviceName(), req.GetEt(),
		req.GetNonce(),
	}, "\n")))
	return hex.EncodeToString(mac.Sum(nil))
}
