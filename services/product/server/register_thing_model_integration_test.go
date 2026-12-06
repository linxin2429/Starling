//go:build integration

package server

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/tsl"
)

// seedWaterPump 是迁移内置并带标准模板的品类「水泵」。
const seedWaterPump = "categories/00000000-0000-7000-8100-000000000006"

func metaOf(err error) map[string]string { return errorx.From(grpcx.FromError(err)).Metadata() }

func reasonOf(err error) string { return errorx.ReasonOf(grpcx.FromError(err)) }

// propertyIndex 返回物模型中标识符为 id 的属性下标。
func propertyIndex(t *testing.T, m *productv1.ThingModel, id string) int {
	t.Helper()
	for i, p := range m.GetProperties() {
		if p.GetIdentifier() == id {
			return i
		}
	}
	t.Fatalf("物模型中没有属性 %s", id)
	return -1
}

// TestThingModelFlow 经 gRPC 走通 G4：以带标准模板的品类创建产品、试算、发布、改类型被拒、回溯、删除要素需确认、
// 版本读取与列表、导出后导入其他产品、BOLA；在库中核对版本、产品与事件。
func TestThingModelFlow(t *testing.T) {
	f := newFlowEnv(t)
	tms := productv1.NewThingModelServiceClient(f.conn)
	tenant := idgen.New()
	owner := f.user(t, tenant)

	product, err := f.products.CreateProduct(owner, &productv1.CreateProductRequest{Product: &productv1.Product{
		DisplayName: "1 号泵", NodeType: productv1.NodeType_NODE_TYPE_DIRECT, Category: seedWaterPump,
	}})
	require.NoError(t, err)
	draftName := product.GetName() + "/thingModelDraft"
	draft, err := tms.GetThingModelDraft(owner, &productv1.GetThingModelDraftRequest{Name: draftName})
	require.NoError(t, err)
	assert.True(t, draft.GetChanged())
	assert.Zero(t, draft.GetBaseVersion())
	assert.Len(t, draft.GetThingModel().GetProperties(), 7, "草稿取自水泵的标准模板")

	check, err := tms.CheckThingModelDraft(owner, &productv1.CheckThingModelDraftRequest{Name: draftName})
	require.NoError(t, err)
	assert.True(t, check.GetPublishable())
	assert.Empty(t, check.GetIssues())
	assert.Equal(t, int32(7), check.GetAddedColumns())

	v1, err := tms.PublishThingModelDraft(owner, &productv1.PublishThingModelDraftRequest{
		Name: draftName, Etag: draft.GetEtag(), Description: "首发",
	})
	require.NoError(t, err)
	assert.Equal(t, int64(1), v1.GetVersion())
	assert.Equal(t, "首发", v1.GetDescription())
	assert.Equal(t, check.GetRowBytes(), v1.GetRowBytes())
	_, err = tms.PublishThingModelDraft(owner, &productv1.PublishThingModelDraftRequest{
		Name: draftName, Etag: draft.GetEtag(),
	})
	assert.Equal(t, errorx.ReasonConflict, reasonOf(err), "发布使草稿 etag 变化")
	_, err = tms.PublishThingModelDraft(owner, &productv1.PublishThingModelDraftRequest{Name: draftName})
	assert.Equal(t, "PRODUCT_TSL_UNCHANGED", reasonOf(err))

	// 改类型：草稿可以保存，发布被拒
	draft, err = tms.GetThingModelDraft(owner, &productv1.GetThingModelDraftRequest{Name: draftName})
	require.NoError(t, err)
	assert.False(t, draft.GetChanged())
	assert.Equal(t, int64(1), draft.GetBaseVersion())
	model := proto.Clone(draft.GetThingModel()).(*productv1.ThingModel)
	speed := model.GetProperties()[propertyIndex(t, model, "speed")]
	speed.DataType = &productv1.DataType{Type: productv1.DataType_TYPE_DOUBLE}
	draft, err = tms.UpdateThingModelDraft(owner, &productv1.UpdateThingModelDraftRequest{
		ThingModelDraft: &productv1.ThingModelDraft{Name: draftName, ThingModel: model, Etag: draft.GetEtag()},
		UpdateMask:      &fieldmaskpb.FieldMask{Paths: []string{"thing_model"}},
	})
	require.NoError(t, err)
	assert.True(t, draft.GetChanged())
	_, err = tms.PublishThingModelDraft(owner, &productv1.PublishThingModelDraftRequest{Name: draftName})
	assert.Equal(t, "PRODUCT_TSL_INCOMPATIBLE", reasonOf(err))
	assert.Equal(t, tsl.RuleTypeChanged, metaOf(err)["rule"])

	// 回溯到 v1，再删除一个属性：收紧项须确认
	draft, err = tms.RevertThingModelDraft(owner, &productv1.RevertThingModelDraftRequest{
		Name: draftName, ThingModelVersion: v1.GetName(),
	})
	require.NoError(t, err)
	assert.False(t, draft.GetChanged())
	model = proto.Clone(draft.GetThingModel()).(*productv1.ThingModel)
	hours := propertyIndex(t, model, "runningHours")
	model.Properties = append(model.Properties[:hours], model.Properties[hours+1:]...)
	_, err = tms.UpdateThingModelDraft(owner, &productv1.UpdateThingModelDraftRequest{
		ThingModelDraft: &productv1.ThingModelDraft{Name: draftName, ThingModel: model},
	})
	require.NoError(t, err)
	_, err = tms.PublishThingModelDraft(owner, &productv1.PublishThingModelDraftRequest{Name: draftName})
	assert.Equal(t, "PRODUCT_TSL_WARNINGS_NOT_ACKNOWLEDGED", reasonOf(err))
	assert.Equal(t, "1", metaOf(err)["count"])
	v2, err := tms.PublishThingModelDraft(owner, &productv1.PublishThingModelDraftRequest{
		Name: draftName, AcknowledgeWarnings: true,
	})
	require.NoError(t, err)
	assert.Equal(t, int64(2), v2.GetVersion())
	assert.Equal(t, v1.GetColumnCount(), v2.GetColumnCount(), "废弃的列保留")

	// 版本：读取、列表（降序、不含内容）与导出
	got, err := tms.GetThingModelVersion(owner, &productv1.GetThingModelVersionRequest{Name: v2.GetName()})
	require.NoError(t, err)
	assert.Len(t, got.GetThingModel().GetProperties(), 6)
	list, err := tms.ListThingModelVersions(owner, &productv1.ListThingModelVersionsRequest{Parent: product.GetName()})
	require.NoError(t, err)
	require.Len(t, list.GetThingModelVersions(), 2)
	assert.Equal(t, int64(2), list.GetThingModelVersions()[0].GetVersion())
	assert.Nil(t, list.GetThingModelVersions()[0].GetThingModel())
	exported, err := tms.ExportThingModelVersion(owner, &productv1.ExportThingModelVersionRequest{Name: v1.GetName()})
	require.NoError(t, err)
	assert.Equal(t, v1.GetContentSha256(), exported.GetContentSha256())
	assert.Equal(t, tsl.Digest([]byte(exported.GetContent())), exported.GetContentSha256())
	var stored string
	f.scalar(t, &stored, "SELECT content FROM product_tsl_version WHERE version = 1 AND product_id = $1",
		product.GetName()[len("products/"):])
	assert.Equal(t, stored, exported.GetContent(), "导出原样返回存储的字节")

	// 导出的文档导入另一个租户的产品（限流按租户计）：草稿与 v1 相同；严格解析拒绝未知字段
	strangerTenant := idgen.New()
	stranger := f.user(t, strangerTenant)
	other, err := f.products.CreateProduct(stranger, &productv1.CreateProductRequest{Product: &productv1.Product{
		DisplayName: "2 号泵", NodeType: productv1.NodeType_NODE_TYPE_DIRECT,
	}})
	require.NoError(t, err)
	imported, err := tms.ImportThingModelDraft(stranger, &productv1.ImportThingModelDraftRequest{
		Name: other.GetName() + "/thingModelDraft", Content: exported.GetContent(),
	})
	require.NoError(t, err)
	first, err := tms.GetThingModelVersion(owner, &productv1.GetThingModelVersionRequest{Name: v1.GetName()})
	require.NoError(t, err)
	assert.True(t, proto.Equal(first.GetThingModel(), imported.GetThingModel()))
	_, err = tms.ImportThingModelDraft(stranger, &productv1.ImportThingModelDraftRequest{
		Name: other.GetName() + "/thingModelDraft", Content: `{"schema":"starling.tsl/v1","x":1}`,
	})
	assert.Equal(t, "PRODUCT_TSL_INVALID", reasonOf(err), "严格解析")

	// BOLA：他租户读不到草稿与版本；回溯到其他产品的版本被拒
	_, err = tms.GetThingModelDraft(stranger, &productv1.GetThingModelDraftRequest{Name: draftName})
	assert.Equal(t, errorx.CodeNotFound, codeOf(err))
	_, err = tms.GetThingModelVersion(stranger, &productv1.GetThingModelVersionRequest{Name: v1.GetName()})
	assert.Equal(t, errorx.CodeNotFound, codeOf(err))
	_, err = tms.ExportThingModelVersion(stranger, &productv1.ExportThingModelVersionRequest{Name: v1.GetName()})
	assert.Equal(t, errorx.CodeNotFound, codeOf(err))
	_, err = tms.RevertThingModelDraft(stranger, &productv1.RevertThingModelDraftRequest{
		Name: other.GetName() + "/thingModelDraft", ThingModelVersion: v1.GetName(),
	})
	assert.Equal(t, "PRODUCT_TSL_VERSION_NOT_FOUND", reasonOf(err))

	// BOLA：他租户对属主产品的写操作、试算与版本列表一律 PRODUCT_NOT_FOUND，属主的草稿、版本、用量与 outbox 不变
	productID := product.GetName()[len("products/"):]
	// ownerRows 返回属主的版本数、outbox 记录数与物模型存储用量
	ownerRows := func() (versions, outbox int, tslBytes int64) {
		f.scalar(t, &versions, "SELECT count(*) FROM product_tsl_version WHERE product_id = $1", productID)
		f.scalar(t, &outbox, "SELECT count(*) FROM mq_outbox WHERE tenant_id = $1", tenant)
		f.scalar(t, &tslBytes, "SELECT tsl_bytes FROM product_tenant_usage WHERE tenant_id = $1", tenant)
		return versions, outbox, tslBytes
	}
	beforeDraft, err := tms.GetThingModelDraft(owner, &productv1.GetThingModelDraftRequest{Name: draftName})
	require.NoError(t, err)
	beforeVersions, beforeOutbox, beforeBytes := ownerRows()
	strangerCalls := map[string]func() error{
		"update": func() error {
			_, err := tms.UpdateThingModelDraft(stranger, &productv1.UpdateThingModelDraftRequest{
				ThingModelDraft: &productv1.ThingModelDraft{Name: draftName, ThingModel: &productv1.ThingModel{}},
				UpdateMask:      &fieldmaskpb.FieldMask{Paths: []string{"thing_model"}},
			})
			return err
		},
		"import": func() error {
			_, err := tms.ImportThingModelDraft(stranger, &productv1.ImportThingModelDraftRequest{
				Name: draftName, Content: exported.GetContent(),
			})
			return err
		},
		"publish": func() error {
			_, err := tms.PublishThingModelDraft(stranger, &productv1.PublishThingModelDraftRequest{
				Name: draftName, AcknowledgeWarnings: true,
			})
			return err
		},
		"revert": func() error {
			_, err := tms.RevertThingModelDraft(stranger, &productv1.RevertThingModelDraftRequest{
				Name: draftName, ThingModelVersion: v1.GetName(),
			})
			return err
		},
		"check": func() error {
			_, err := tms.CheckThingModelDraft(stranger, &productv1.CheckThingModelDraftRequest{Name: draftName})
			return err
		},
		"list_versions": func() error {
			_, err := tms.ListThingModelVersions(stranger, &productv1.ListThingModelVersionsRequest{
				Parent: product.GetName(),
			})
			return err
		},
	}
	for name, call := range strangerCalls {
		assert.Equal(t, "PRODUCT_NOT_FOUND", reasonOf(call()), name)
	}
	afterDraft, err := tms.GetThingModelDraft(owner, &productv1.GetThingModelDraftRequest{Name: draftName})
	require.NoError(t, err)
	afterVersions, afterOutbox, afterBytes := ownerRows()
	assert.Equal(t, beforeDraft.GetEtag(), afterDraft.GetEtag(), "草稿 etag 不变")
	assert.True(t, proto.Equal(beforeDraft.GetThingModel(), afterDraft.GetThingModel()), "草稿内容不变")
	assert.Equal(t, beforeVersions, afterVersions, "没有新增版本")
	assert.Equal(t, beforeOutbox, afterOutbox, "没有新增事件与审计")
	assert.Equal(t, beforeBytes, afterBytes, "物模型存储用量不变")

	// 库与 outbox：产品版本号与 revision、两次发布的事件与审计
	updated, err := f.products.GetProduct(owner, &productv1.GetProductRequest{Name: product.GetName()})
	require.NoError(t, err)
	assert.Equal(t, int64(2), updated.GetThingModelVersion())
	for subject, want := range map[string]int{
		"dom.product.tsl.published":                   2,
		"audit.product.thing_model_version.published": 2,
		"audit.product.thing_model_draft.updated":     2,
		"audit.product.thing_model_draft.reverted":    1,
		"dom.product.product.changed":                 3, // 创建 + 两次发布
	} {
		var n int
		f.scalar(t, &n, "SELECT count(*) FROM mq_outbox WHERE subject = $1 AND tenant_id = $2", subject, tenant)
		assert.Equal(t, want, n, subject)
	}
	var imports int
	f.scalar(t, &imports, "SELECT count(*) FROM mq_outbox WHERE subject = $1 AND tenant_id = $2",
		"audit.product.thing_model_draft.imported", strangerTenant)
	assert.Equal(t, 1, imports)
	_, body := f.adminGet(t, "/metrics")
	assert.Contains(t, body, `iot_product_tsl_publishes_total{result="published"} 2`)
	assert.Contains(t, body, `iot_product_tsl_publishes_total{result="incompatible"} 1`)
}

// TestThingModelBudgetAndRateLimit 覆盖超预算被拒（试算给出余量）与按租户限流（超出返回 RATE_LIMITED 且带 retry_after_ms）。
func TestThingModelBudgetAndRateLimit(t *testing.T) {
	f := newFlowEnv(t)
	tms := productv1.NewThingModelServiceClient(f.conn)
	owner := f.user(t, idgen.New())
	product, err := f.products.CreateProduct(owner, &productv1.CreateProductRequest{Product: &productv1.Product{
		DisplayName: "大模型", NodeType: productv1.NodeType_NODE_TYPE_DIRECT,
	}})
	require.NoError(t, err)
	draftName := product.GetName() + "/thingModelDraft"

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
	_, err = tms.UpdateThingModelDraft(owner, &productv1.UpdateThingModelDraftRequest{
		ThingModelDraft: &productv1.ThingModelDraft{Name: draftName, ThingModel: model},
	})
	require.NoError(t, err)
	check, err := tms.CheckThingModelDraft(owner, &productv1.CheckThingModelDraftRequest{Name: draftName})
	require.NoError(t, err)
	assert.False(t, check.GetPublishable())
	assert.Equal(t, int32(50268), check.GetRowBytes())
	require.NotEmpty(t, check.GetIssues())
	assert.Equal(t, tsl.RuleBudgetExceeded, check.GetIssues()[0].GetRule())
	_, err = tms.PublishThingModelDraft(owner, &productv1.PublishThingModelDraftRequest{Name: draftName})
	assert.Equal(t, "PRODUCT_TSL_BUDGET_EXCEEDED", reasonOf(err))
	assert.Equal(t, "50268", metaOf(err)["row_bytes"])
	assert.Equal(t, "40960", metaOf(err)["budget_bytes"])

	// 限流（默认每副本每租户 2 次/秒、突发 10）：连续试算很快被拒，拒绝时没有副作用
	var limited error
	for range 20 {
		if _, err := tms.CheckThingModelDraft(owner, &productv1.CheckThingModelDraftRequest{Name: draftName}); err != nil {
			limited = err
			break
		}
	}
	require.Error(t, limited)
	assert.Equal(t, errorx.ReasonRateLimited, reasonOf(limited))
	assert.Equal(t, errorx.CodeResourceExhausted, codeOf(limited))
	assert.NotEmpty(t, metaOf(limited)["retry_after_ms"])
	_, body := f.adminGet(t, "/metrics")
	assert.True(t, strings.Contains(body, `iot_ratelimit_requests_total{limiter="product_tsl_compute",result="limited"}`))
}
