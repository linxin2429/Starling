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
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/topic"
)

// TestTopicClassFlow 经 gRPC 走通 G5：创建（规则校验、path 重复）、读取与列表、更新（etag）、跨产品子资源名、
// 他租户 BOLA、已发布产品只允许新增、撤销发布后删除、每产品 50 个的配额；在库中核对产品 revision、事件与审计。
func TestTopicClassFlow(t *testing.T) {
	f := newFlowEnv(t)
	tcs := productv1.NewTopicClassServiceClient(f.conn)
	tms := productv1.NewThingModelServiceClient(f.conn)
	tenant, strangerTenant := idgen.New(), idgen.New()
	owner, stranger := f.user(t, tenant), f.user(t, strangerTenant)

	product, err := f.products.CreateProduct(owner, &productv1.CreateProductRequest{Product: &productv1.Product{
		DisplayName: "1 号泵", NodeType: productv1.NodeType_NODE_TYPE_DIRECT, Category: seedWaterPump,
	}})
	require.NoError(t, err)
	create := func(parent, path string, access productv1.TopicClass_Access) (*productv1.TopicClass, error) {
		return tcs.CreateTopicClass(owner, &productv1.CreateTopicClassRequest{
			Parent: parent, TopicClass: &productv1.TopicClass{Path: path, Access: access, Description: "d"},
		})
	}

	up, err := create(product.GetName(), "telemetry/up", productv1.TopicClass_ACCESS_PUB)
	require.NoError(t, err)
	assert.True(t, strings.HasPrefix(up.GetName(), product.GetName()+"/topicClasses/"))
	assert.Equal(t, "/"+product.GetProductKey()+"/${deviceName}/user/telemetry/up", up.GetTopic())
	assert.Equal(t, `"1"`, up.GetEtag())
	down, err := create(product.GetName(), "cmd/+/#", productv1.TopicClass_ACCESS_SUB)
	require.NoError(t, err)

	// 规则：protovalidate 拦截格式，protocol/topic 判定通配符的使用
	_, err = create(product.GetName(), "cmd/+", productv1.TopicClass_ACCESS_PUB)
	assert.Equal(t, "TOPIC_CLASS_INVALID", reasonOf(err))
	assert.Equal(t, topic.RuleWildcardNotAllowed, metaOf(err)["rule"])
	_, err = create(product.GetName(), "#/x", productv1.TopicClass_ACCESS_SUB)
	assert.Equal(t, topic.RuleWildcardPosition, metaOf(err)["rule"])
	_, err = create(product.GetName(), "a//b", productv1.TopicClass_ACCESS_PUB)
	assert.Equal(t, errorx.CodeInvalidArgument, codeOf(err))
	_, err = create(product.GetName(), "telemetry", productv1.TopicClass_ACCESS_UNSPECIFIED)
	assert.Equal(t, errorx.CodeInvalidArgument, codeOf(err), "access 必填")
	_, err = create(product.GetName(), "telemetry/up", productv1.TopicClass_ACCESS_SUB)
	assert.Equal(t, "TOPIC_CLASS_PATH_DUPLICATED", reasonOf(err))
	assert.Equal(t, "telemetry/up", metaOf(err)["path"])

	got, err := tcs.GetTopicClass(owner, &productv1.GetTopicClassRequest{Name: up.GetName()})
	require.NoError(t, err)
	assert.True(t, proto.Equal(up, got))
	list, err := tcs.ListTopicClasses(owner, &productv1.ListTopicClassesRequest{Parent: product.GetName()})
	require.NoError(t, err)
	require.Len(t, list.GetTopicClasses(), 2)
	assert.Equal(t, down.GetName(), list.GetTopicClasses()[0].GetName(), "按 path 升序")

	up, err = tcs.UpdateTopicClass(owner, &productv1.UpdateTopicClassRequest{
		TopicClass: &productv1.TopicClass{Name: up.GetName(), Access: productv1.TopicClass_ACCESS_ALL, Etag: up.GetEtag()},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"access"}},
	})
	require.NoError(t, err)
	assert.Equal(t, productv1.TopicClass_ACCESS_ALL, up.GetAccess())
	assert.Equal(t, "d", up.GetDescription(), "掩码之外的字段不变")
	_, err = tcs.UpdateTopicClass(owner, &productv1.UpdateTopicClassRequest{
		TopicClass: &productv1.TopicClass{Name: up.GetName(), Description: "x", Etag: `"1"`},
	})
	assert.Equal(t, errorx.ReasonConflict, reasonOf(err))

	// 跨产品的子资源名：Topic 类必须属于路径中的产品
	other, err := f.products.CreateProduct(owner, &productv1.CreateProductRequest{Product: &productv1.Product{
		DisplayName: "2 号泵", NodeType: productv1.NodeType_NODE_TYPE_DIRECT,
	}})
	require.NoError(t, err)
	foreign := other.GetName() + "/topicClasses/" + strings.TrimPrefix(up.GetName(), product.GetName()+"/topicClasses/")
	_, err = tcs.GetTopicClass(owner, &productv1.GetTopicClassRequest{Name: foreign})
	assert.Equal(t, "TOPIC_CLASS_NOT_FOUND", reasonOf(err))
	_, err = tcs.DeleteTopicClass(owner, &productv1.DeleteTopicClassRequest{Name: foreign})
	assert.Equal(t, "TOPIC_CLASS_NOT_FOUND", reasonOf(err))

	// BOLA：他租户对属主产品的读写一律 PRODUCT_NOT_FOUND，属主的数据、revision 与 outbox 不变
	productID := strings.TrimPrefix(product.GetName(), "products/")
	ownerState := func() (classes, outbox int, revision int64) {
		f.scalar(t, &classes, "SELECT count(*) FROM product_topic_class WHERE tenant_id = $1", tenant)
		f.scalar(t, &outbox, "SELECT count(*) FROM mq_outbox WHERE tenant_id = $1", tenant)
		f.scalar(t, &revision, "SELECT revision FROM product WHERE id = $1", productID)
		return classes, outbox, revision
	}
	beforeClasses, beforeOutbox, beforeRevision := ownerState()
	strangerCalls := map[string]func() error{
		"get": func() error {
			_, err := tcs.GetTopicClass(stranger, &productv1.GetTopicClassRequest{Name: up.GetName()})
			return err
		},
		"list": func() error {
			_, err := tcs.ListTopicClasses(stranger, &productv1.ListTopicClassesRequest{Parent: product.GetName()})
			return err
		},
		"create": func() error {
			_, err := tcs.CreateTopicClass(stranger, &productv1.CreateTopicClassRequest{
				Parent: product.GetName(), TopicClass: &productv1.TopicClass{Path: "x", Access: productv1.TopicClass_ACCESS_PUB},
			})
			return err
		},
		"update": func() error {
			_, err := tcs.UpdateTopicClass(stranger, &productv1.UpdateTopicClassRequest{
				TopicClass: &productv1.TopicClass{Name: up.GetName(), Description: "x"},
			})
			return err
		},
		"delete": func() error {
			_, err := tcs.DeleteTopicClass(stranger, &productv1.DeleteTopicClassRequest{Name: up.GetName()})
			return err
		},
	}
	for name, call := range strangerCalls {
		assert.Equal(t, "PRODUCT_NOT_FOUND", reasonOf(call()), name)
	}
	afterClasses, afterOutbox, afterRevision := ownerState()
	assert.Equal(t, beforeClasses, afterClasses)
	assert.Equal(t, beforeOutbox, afterOutbox)
	assert.Equal(t, beforeRevision, afterRevision)

	// 已发布：只允许新增，修改（含描述）与删除都被拒；撤销发布后可以删除
	_, err = tms.PublishThingModelDraft(owner, &productv1.PublishThingModelDraftRequest{
		Name: product.GetName() + "/thingModelDraft",
	})
	require.NoError(t, err)
	_, err = f.products.PublishProduct(owner, &productv1.PublishProductRequest{Name: product.GetName()})
	require.NoError(t, err)
	_, err = tcs.UpdateTopicClass(owner, &productv1.UpdateTopicClassRequest{
		TopicClass: &productv1.TopicClass{Name: up.GetName(), Access: productv1.TopicClass_ACCESS_PUB},
	})
	assert.Equal(t, "PRODUCT_PUBLISHED_IMMUTABLE", reasonOf(err))
	assert.Equal(t, "topic_class.access", metaOf(err)["field"])
	_, err = tcs.DeleteTopicClass(owner, &productv1.DeleteTopicClassRequest{Name: down.GetName()})
	assert.Equal(t, "PRODUCT_PUBLISHED_IMMUTABLE", reasonOf(err))
	_, err = tcs.UpdateTopicClass(owner, &productv1.UpdateTopicClassRequest{
		TopicClass: &productv1.TopicClass{Name: up.GetName(), Description: "已发布改描述"},
	})
	assert.Equal(t, "PRODUCT_PUBLISHED_IMMUTABLE", reasonOf(err))
	assert.Equal(t, "topic_class.description", metaOf(err)["field"])
	_, err = create(product.GetName(), "event/alarm", productv1.TopicClass_ACCESS_PUB)
	require.NoError(t, err)
	_, err = f.products.UnpublishProduct(owner, &productv1.UnpublishProductRequest{Name: product.GetName()})
	require.NoError(t, err)
	_, err = tcs.DeleteTopicClass(owner, &productv1.DeleteTopicClassRequest{Name: down.GetName(), Etag: down.GetEtag()})
	require.NoError(t, err)

	// 配额：每产品 50 个，第 51 个返回 QUOTA_EXCEEDED
	for i := range 50 {
		_, err := create(other.GetName(), fmt.Sprintf("q/%02d", i), productv1.TopicClass_ACCESS_PUB)
		require.NoError(t, err, i)
	}
	_, err = create(other.GetName(), "q/50", productv1.TopicClass_ACCESS_PUB)
	assert.Equal(t, errorx.ReasonQuotaExceeded, reasonOf(err))
	assert.Equal(t, "topic_classes_per_product", metaOf(err)["quota"])

	// 库与 outbox：每次 Topic 类变更都递增产品 revision 并发布 product.changed
	var changes int
	f.scalar(t, &changes, `SELECT count(*) FROM mq_outbox WHERE subject = 'dom.product.product.changed'
AND tenant_id = $1`, tenant)
	// 第一个产品：创建 1 + Topic 类变更 5（创建 3、更新 1、删除 1）+ 物模型发布 1 + 发布与撤销发布 2；
	// 第二个产品：创建 1 + Topic 类创建 50
	assert.Equal(t, 9+51, changes)
	for subject, want := range map[string]int{
		"audit.product.topic_class.created": 53, "audit.product.topic_class.updated": 1,
		"audit.product.topic_class.deleted": 1,
	} {
		var n int
		f.scalar(t, &n, "SELECT count(*) FROM mq_outbox WHERE subject = $1 AND tenant_id = $2", subject, tenant)
		assert.Equal(t, want, n, subject)
	}
	_, body := f.adminGet(t, "/metrics")
	assert.Contains(t, body, `iot_product_quota_rejections_total{quota="topic_classes_per_product"} 1`)
}
