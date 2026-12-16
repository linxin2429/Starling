//go:build integration

package server

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

// seedEnvironment 是迁移内置的顶级品类「环境监测」。
const seedEnvironment = "categories/00000000-0000-7000-8100-000000000001"

// flowEnv 是品类与产品装配集成测试的环境：运行中的 product、超级用户连接与各主体的调用上下文。
type flowEnv struct {
	*testEnv
	admin      *pgx.Conn
	categories productv1.CategoryServiceClient
	products   productv1.ProductServiceClient
}

func newFlowEnv(t *testing.T) *flowEnv {
	t.Helper()
	e := startServer(t)
	admin, err := pgx.Connect(t.Context(), pg.AdminDSNFor(t, e.db.Database.Name))
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Close(context.Background()) })
	return &flowEnv{
		testEnv: e, admin: admin, categories: productv1.NewCategoryServiceClient(e.conn),
		products: productv1.NewProductServiceClient(e.conn),
	}
}

// as 返回以主体 p（经 apigw 签发的内部令牌）调用的 context。
func (f *flowEnv) as(t *testing.T, p *principal.Principal) context.Context {
	t.Helper()
	return metadata.AppendToOutgoingContext(t.Context(), grpcx.HeaderPrincipal, f.apigw.Token(t, p))
}

func (f *flowEnv) user(t *testing.T, tenant uuid.UUID) context.Context {
	t.Helper()
	return f.as(t, &principal.Principal{
		Type: principal.TypeUser, ID: "u-" + tenant.String()[:8], TenantID: tenant.String(), Roles: []string{"product_admin"},
	})
}

func codeOf(err error) errorx.Code { return errorx.CodeOf(grpcx.FromError(err)) }

// scalar 以超级用户读取一个值。
func (f *flowEnv) scalar(t *testing.T, dest any, query string, args ...any) {
	t.Helper()
	require.NoError(t, f.admin.QueryRow(t.Context(), query, args...).Scan(dest))
}

func templateProto() *productv1.ThingModel {
	return &productv1.ThingModel{Properties: []*productv1.PropertyDefinition{
		{
			Identifier: "temperature", DisplayName: "温度", AccessMode: productv1.PropertyDefinition_ACCESS_MODE_READ_ONLY,
			DataType: &productv1.DataType{Type: productv1.DataType_TYPE_DOUBLE, Specs: &productv1.DataType_FloatSpecs{
				FloatSpecs: &productv1.FloatSpecs{Unit: "℃"},
			}},
		},
		{
			Identifier: "target", DisplayName: "目标温度", AccessMode: productv1.PropertyDefinition_ACCESS_MODE_READ_WRITE,
			DataType: &productv1.DataType{Type: productv1.DataType_TYPE_INT, Specs: &productv1.DataType_IntegerSpecs{
				IntegerSpecs: &productv1.IntegerSpecs{},
			}},
		},
	}}
}

// TestCategoryAndProductFlow 经 gRPC 走通品类与产品的全部方法，并在库中核对草稿、密钥、路由与用量。
func TestCategoryAndProductFlow(t *testing.T) {
	f := newFlowEnv(t)
	platform := f.user(t, biz.PlatformTenantID)
	tenant := idgen.New()
	owner := f.user(t, tenant)

	// 品类：非平台租户写入被拒；平台租户创建带标准模板的子品类
	_, err := f.categories.CreateCategory(owner, &productv1.CreateCategoryRequest{
		Category: &productv1.Category{Code: "thermostat_it", DisplayName: "温控器"},
	})
	assert.Equal(t, errorx.CodePermissionDenied, codeOf(err), "非平台租户写品类被拒")
	category, err := f.categories.CreateCategory(platform, &productv1.CreateCategoryRequest{
		Category: &productv1.Category{
			Code: "thermostat_it", DisplayName: "温控器", Parent: seedEnvironment, ThingModel: templateProto(),
		},
	})
	require.NoError(t, err)
	assert.Nil(t, category.GetThingModel().GetProperties()[1].GetDataType().GetIntegerSpecs(), "空约束规范化为未设置")
	_, err = f.categories.UpdateCategory(owner, &productv1.UpdateCategoryRequest{
		Category:   &productv1.Category{Name: category.GetName(), DisplayName: "改名"},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"display_name"}},
	})
	assert.Equal(t, errorx.CodePermissionDenied, codeOf(err), "非平台租户更新品类被拒")
	_, err = f.categories.DeleteCategory(owner, &productv1.DeleteCategoryRequest{Name: category.GetName()})
	assert.Equal(t, errorx.CodePermissionDenied, codeOf(err), "非平台租户删除品类被拒")
	got, err := f.categories.GetCategory(owner, &productv1.GetCategoryRequest{Name: category.GetName()})
	require.NoError(t, err)
	assert.True(t, proto.Equal(category, got))
	list, err := f.categories.ListCategories(owner, &productv1.ListCategoriesRequest{
		Filter: `parent = "` + seedEnvironment + `"`,
	})
	require.NoError(t, err)
	assert.Equal(t, int32(2), list.GetTotalSize())

	// 以品类创建产品：草稿行与模板的规范字节相同（第 5.5 节）
	product, err := f.products.CreateProduct(owner, &productv1.CreateProductRequest{Product: &productv1.Product{
		DisplayName: "客厅温控器", NodeType: productv1.NodeType_NODE_TYPE_DIRECT, Category: category.GetName(),
	}})
	require.NoError(t, err)
	assert.Len(t, product.GetProductKey(), 11)
	assert.Equal(t, int64(300), product.GetRuntime().GetHeartbeatInterval().GetSeconds(), "配置默认值")
	var draft, draftSHA, tmpl, tmplSHA string
	productID := product.GetName()[len("products/"):]
	f.scalar(t, &draft, "SELECT content FROM product_tsl_draft WHERE product_id = $1", productID)
	f.scalar(t, &draftSHA, "SELECT content_sha256 FROM product_tsl_draft WHERE product_id = $1", productID)
	f.scalar(t, &tmpl, "SELECT thing_model FROM product_category WHERE code = 'thermostat_it'")
	f.scalar(t, &tmplSHA, "SELECT thing_model_sha256 FROM product_category WHERE code = 'thermostat_it'")
	assert.Equal(t, tmpl, draft)
	assert.Equal(t, tmplSHA, draftSHA)

	// 查看与重置密钥：明文只在专用响应中，库中只有密文，Product 响应不含密钥
	revealed, err := f.products.RevealProductSecret(owner, &productv1.RevealProductSecretRequest{Name: product.GetName()})
	require.NoError(t, err)
	secret := revealed.GetProductSecret()
	assert.Regexp(t, `^[A-Za-z0-9]{32}$`, secret)
	var cipher []byte
	f.scalar(t, &cipher, "SELECT secret_cipher FROM product WHERE id = $1", productID)
	assert.NotContains(t, string(cipher), secret, "库中只有密文")
	raw, err := proto.Marshal(product)
	require.NoError(t, err)
	assert.NotContains(t, string(raw), secret, "Product 不含密钥")
	reset, err := f.products.ResetProductSecret(owner, &productv1.ResetProductSecretRequest{Name: product.GetName()})
	require.NoError(t, err)
	assert.NotEqual(t, secret, reset.GetProductSecret())
	revealed, err = f.products.RevealProductSecret(owner, &productv1.RevealProductSecretRequest{Name: product.GetName()})
	require.NoError(t, err)
	assert.Equal(t, reset.GetProductSecret(), revealed.GetProductSecret(), "旧值立即失效")
	// request_id 只接受、不去重：同一 request_id 重复提交返回同一明文（各写一条审计，见下方计数）
	revealReq := &productv1.RevealProductSecretRequest{Name: product.GetName(), RequestId: uuid.NewString()}
	for range 2 {
		revealed, err = f.products.RevealProductSecret(owner, revealReq)
		require.NoError(t, err)
		assert.Equal(t, reset.GetProductSecret(), revealed.GetProductSecret())
	}
	_, err = f.products.RevealProductSecret(owner, &productv1.RevealProductSecretRequest{
		Name: product.GetName(), RequestId: "not-a-uuid",
	})
	assert.Equal(t, errorx.CodeInvalidArgument, codeOf(err), "request_id 须为 UUID")
	app := f.as(t, &principal.Principal{
		Type: principal.TypeApp, ID: "app-1", TenantID: tenant.String(), Roles: []string{"product_admin"},
		Scopes: []string{"product:*:*"},
	})
	_, err = f.products.RevealProductSecret(app, &productv1.RevealProductSecretRequest{Name: product.GetName()})
	assert.Equal(t, errorx.CodePermissionDenied, codeOf(err), "应用主体不能查看密钥")

	// 更新：省略掩码只带一个运行配置叶子；已发布前可改接入配置
	updated, err := f.products.UpdateProduct(owner, &productv1.UpdateProductRequest{Product: &productv1.Product{
		Name: product.GetName(), Runtime: &productv1.RuntimeConfig{DebugEnabled: true},
	}})
	require.NoError(t, err)
	assert.True(t, updated.GetRuntime().GetDebugEnabled())
	assert.Equal(t, product.GetRuntime().GetHeartbeatInterval().GetSeconds(),
		updated.GetRuntime().GetHeartbeatInterval().GetSeconds())
	_, err = f.products.UpdateProduct(owner, &productv1.UpdateProductRequest{
		Product:    &productv1.Product{Name: product.GetName(), Access: &productv1.AccessConfig{JitpEnabled: true}},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"access.jitp_enabled"}},
	})
	assert.Equal(t, errorx.CodeInvalidArgument, codeOf(err), "跨字段规则 jitp_requires_x509")
	_, err = f.products.PublishProduct(owner, &productv1.PublishProductRequest{Name: product.GetName()})
	assert.Equal(t, errorx.CodeFailedPrecondition, codeOf(err), "尚无已发布的物模型")

	// 复制：草稿字节与 Topic 类随之复制
	_, err = f.admin.Exec(t.Context(), `INSERT INTO product_topic_class (id, tenant_id, product_id, path, access,
created_by, updated_by) VALUES ($1, $2, $3, 'telemetry/up', 'pub', 's', 's')`, idgen.New(), tenant, productID)
	require.NoError(t, err)
	copied, err := f.products.CopyProduct(owner, &productv1.CopyProductRequest{
		Name: product.GetName(), DisplayName: "书房温控器",
	})
	require.NoError(t, err)
	copiedID := copied.GetName()[len("products/"):]
	var copiedDraft string
	var classes int
	f.scalar(t, &copiedDraft, "SELECT content FROM product_tsl_draft WHERE product_id = $1", copiedID)
	f.scalar(t, &classes, "SELECT count(*) FROM product_topic_class WHERE product_id = $1", copiedID)
	assert.Equal(t, draft, copiedDraft)
	assert.Equal(t, 1, classes)
	assert.True(t, copied.GetRuntime().GetDebugEnabled(), "复制运行配置")

	f.checkDeletionGuard(owner, t, tenant, copied, copiedID)

	// 删除：路由写墓碑，产品数 − 1，tsl_bytes 保留到 P4 清理
	_, err = f.products.DeleteProduct(owner, &productv1.DeleteProductRequest{Name: copied.GetName(), Etag: copied.GetEtag()})
	require.NoError(t, err)
	_, err = f.products.GetProduct(owner, &productv1.GetProductRequest{Name: copied.GetName()})
	assert.Equal(t, errorx.CodeNotFound, codeOf(err))
	var tombstones, count int
	var tslBytes int64
	f.scalar(t, &tombstones, "SELECT count(*) FROM product_key_route WHERE product_id = $1 AND deleted_at IS NOT NULL",
		copiedID)
	f.scalar(t, &count, "SELECT product_count FROM product_tenant_usage WHERE tenant_id = $1", tenant)
	f.scalar(t, &tslBytes, "SELECT tsl_bytes FROM product_tenant_usage WHERE tenant_id = $1", tenant)
	assert.Equal(t, 1, tombstones)
	assert.Equal(t, 1, count)
	assert.Equal(t, 2*(biz.ProductOverheadBytes+int64(len(draft))), tslBytes)
	products, err := f.products.ListProducts(owner, &productv1.ListProductsRequest{})
	require.NoError(t, err)
	assert.Equal(t, int32(1), products.GetTotalSize())

	// 事件与审计都经 outbox 写出（同事务）
	var changed, deleted, revealedAudits int
	f.scalar(t, &changed, "SELECT count(*) FROM mq_outbox WHERE subject = 'dom.product.product.changed'")
	f.scalar(t, &deleted, "SELECT count(*) FROM mq_outbox WHERE subject = 'dom.product.product.deleted'")
	f.scalar(t, &revealedAudits, "SELECT count(*) FROM mq_outbox WHERE subject = 'audit.product.product.secret_revealed'")
	assert.Equal(t, 1, deleted)
	assert.Equal(t, 4, revealedAudits, "每次查看密钥都写审计，同一 request_id 重复提交也写")
	assert.Equal(t, 5, changed, "创建、重置密钥、更新、复制、删除各一次")
	// audit: true 的方法成功调用恰好一条审计；失败的调用（跨字段规则、未发布物模型、鉴权拒绝）不写审计
	for subject, want := range map[string]int{
		"audit.product.category.created":     1,
		"audit.product.product.created":      1,
		"audit.product.product.secret_reset": 1,
		"audit.product.product.updated":      1,
		"audit.product.product.copied":       1,
		"audit.product.product.deleted":      1,
		"audit.product.product.published":    0,
	} {
		var n int
		f.scalar(t, &n, "SELECT count(*) FROM mq_outbox WHERE subject = $1", subject)
		assert.Equal(t, want, n, subject)
	}
	var auditTenant string
	f.scalar(t, &auditTenant, "SELECT tenant_id::text FROM mq_outbox WHERE subject = 'audit.product.category.created'")
	assert.Equal(t, biz.PlatformTenantID.String(), auditTenant, "品类审计记在平台租户名下")
}

// TestProductPermissionMatrix 在同一真实产品上区分缺少读取权限与跨租户访问，核对拒绝前后的状态。
func TestProductPermissionMatrix(t *testing.T) {
	f := newFlowEnv(t)
	tenant := idgen.New()
	owner, stranger := f.user(t, tenant), f.user(t, idgen.New())
	created, err := f.products.CreateProduct(owner, &productv1.CreateProductRequest{Product: &productv1.Product{
		DisplayName: "泵站水泵", NodeType: productv1.NodeType_NODE_TYPE_DIRECT, Category: seedWaterPump,
	}})
	require.NoError(t, err)
	name := created.GetName()
	// 先发布物模型，使发布产品的前置条件成立。
	tms := productv1.NewThingModelServiceClient(f.conn)
	_, err = tms.PublishThingModelDraft(owner, &productv1.PublishThingModelDraftRequest{Name: name + "/thingModelDraft"})
	require.NoError(t, err)
	get := &productv1.GetProductRequest{Name: name}
	product, err := f.products.GetProduct(owner, get)
	require.NoError(t, err)

	reader := f.as(t, &principal.Principal{
		Type: principal.TypeUser, ID: idgen.NewString(), TenantID: tenant.String(), Roles: []string{"category_reader"},
	})
	_, err = f.categories.GetCategory(reader, &productv1.GetCategoryRequest{Name: seedWaterPump})
	require.NoError(t, err)
	got, err := f.products.GetProduct(reader, get)
	assert.Equal(t, errorx.CodePermissionDenied, codeOf(err))
	assert.Nil(t, got)
	list, err := f.products.ListProducts(reader, &productv1.ListProductsRequest{})
	assert.Equal(t, errorx.CodePermissionDenied, codeOf(err))
	assert.Nil(t, list)

	// 他租户管理员有产品全部权限。列表为空，按名称读写统一隐藏目标，不能复制到调用者的租户。
	list, err = f.products.ListProducts(stranger, &productv1.ListProductsRequest{})
	require.NoError(t, err)
	assert.Empty(t, list.GetProducts())
	assert.Zero(t, list.GetTotalSize())
	type state struct {
		revision             int64
		status, secretDigest string
		products, outbox     int
	}
	snapshot := func() state {
		t.Helper()
		var s state
		require.NoError(t, f.admin.QueryRow(t.Context(), `SELECT revision, state, encode(sha256(secret_cipher), 'hex'),
(SELECT count(*) FROM product), (SELECT count(*) FROM mq_outbox)
FROM product WHERE tenant_id = $1 AND id = $2 AND deleted_at IS NULL`, tenant, name[len("products/"):]).
			Scan(&s.revision, &s.status, &s.secretDigest, &s.products, &s.outbox))
		return s
	}
	hidden := func(resp proto.Message, err error) {
		t.Helper()
		require.Equal(t, errorx.CodeNotFound, codeOf(err))
		assert.Equal(t, "PRODUCT_NOT_FOUND", reasonOf(err))
		assert.Nil(t, resp)
	}

	before := snapshot()
	hidden(f.products.GetProduct(stranger, get))
	hidden(f.products.UpdateProduct(stranger, &productv1.UpdateProductRequest{
		Product:    &productv1.Product{Name: name, DisplayName: "改名", Etag: product.GetEtag()},
		UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"display_name"}},
	}))
	hidden(f.products.CopyProduct(stranger, &productv1.CopyProductRequest{Name: name, DisplayName: "副本"}))
	hidden(f.products.RevealProductSecret(stranger, &productv1.RevealProductSecretRequest{Name: name}))
	hidden(f.products.ResetProductSecret(stranger, &productv1.ResetProductSecretRequest{Name: name}))
	hidden(f.products.DeleteProduct(stranger, &productv1.DeleteProductRequest{Name: name, Etag: product.GetEtag()}))
	publish := &productv1.PublishProductRequest{Name: name, Etag: product.GetEtag()}
	hidden(f.products.PublishProduct(stranger, publish))
	assert.Equal(t, before, snapshot())

	published, err := f.products.PublishProduct(owner, publish)
	require.NoError(t, err)
	before = snapshot()
	unpublish := &productv1.UnpublishProductRequest{Name: name, Etag: published.GetEtag()}
	hidden(f.products.UnpublishProduct(stranger, unpublish))
	assert.Equal(t, before, snapshot())
	_, err = f.products.UnpublishProduct(owner, unpublish)
	require.NoError(t, err)
}

// checkDeletionGuard 在同一产品上验证两种拒绝都未写入，并核对到达 device 的请求。
func (f *flowEnv) checkDeletionGuard(ctx context.Context, t *testing.T, tenant uuid.UUID,
	p *productv1.Product, id string,
) {
	t.Helper()
	for _, tc := range []struct {
		count  int64
		reason string
	}{
		{1, "PRODUCT_HAS_DEVICES"},
		{-1, errorx.ReasonUnavailable},
	} {
		f.counts.count.Store(tc.count)
		before := f.counts.calls.Load()
		_, err := f.products.DeleteProduct(ctx, &productv1.DeleteProductRequest{Name: p.GetName(), Etag: p.GetEtag()})
		require.Error(t, err)
		require.Equal(t, tc.reason, errorx.ReasonOf(err))
		require.Equal(t, before+1, f.counts.calls.Load(), "每次只请求一次，不重试")
		req := f.counts.request.Load()
		require.Equal(t, tenant.String(), req.GetTenantId())
		require.Equal(t, id, req.GetProductId())
		got, err := f.products.GetProduct(ctx, &productv1.GetProductRequest{Name: p.GetName()})
		require.NoError(t, err)
		assert.Equal(t, p.GetEtag(), got.GetEtag())
	}
	f.counts.count.Store(0)
}
