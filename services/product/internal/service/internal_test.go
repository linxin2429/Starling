package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/product/internal/biz"
	"github.com/linxin2429/Starling/services/product/internal/biz/mock"
)

var (
	intSvcProduct = uuid.MustParse("0193a1b2-0000-7000-8000-0000000000ee")
	intSvcClass   = uuid.MustParse("0193a1b2-0000-7000-8000-0000000000ef")
	intSvcKey     = "a1B2c3D4e5F"
)

type internalSvcEnv struct {
	routes   *mock.MockRouteResolver
	products *mock.MockProductRepo
	classes  *mock.MockTopicClassRepo
	models   *mock.MockThingModelRepo
	secrets  *mock.MockProductSecrets
	metrics  *mock.MockInternalMetrics
	svc      *InternalService
	ctx      context.Context
}

func newInternalSvcEnv(t *testing.T) *internalSvcEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	e := &internalSvcEnv{
		routes: mock.NewMockRouteResolver(ctrl), products: mock.NewMockProductRepo(ctrl),
		classes: mock.NewMockTopicClassRepo(ctrl), models: mock.NewMockThingModelRepo(ctrl),
		secrets: mock.NewMockProductSecrets(ctrl), metrics: mock.NewMockInternalMetrics(ctrl),
		// 内部接口的调用方是服务主体：令牌不带租户
		ctx: principal.WithPrincipal(context.Background(), &principal.Principal{Type: principal.TypeService, ID: "device"}),
	}
	e.svc = NewInternalService(biz.NewInternalUsecase(biz.InternalDeps{
		Tx: directTx{}, Routes: e.routes, Products: e.products, TopicClasses: e.classes, ThingModels: e.models,
		Secrets: e.secrets, Metrics: e.metrics,
	}))
	return e
}

// intSvcRow 返回已补齐默认值的产品（data 回读时补齐，第 5.2 节）。
func intSvcRow() *biz.Product {
	return &biz.Product{
		ID: intSvcProduct, TenantID: svcTenant, ProductKey: intSvcKey, NodeType: biz.NodeGateway,
		DataFormat: biz.DataFormatAlinkJSON, State: biz.ProductPublished, ThingModelVersion: 2, Revision: 9,
		ProductSettings: biz.ProductSettings{
			DisplayName: "网关",
			Access: biz.AccessConfig{
				AuthTypes: []biz.AuthType{biz.AuthDeviceSecret}, TokenTTL: biz.DurationUnset,
				PasswordMaxTTL: biz.DurationUnset,
			}.WithDefaults(),
			Runtime: biz.RuntimeConfig{
				HeartbeatInterval: biz.DurationUnset, OfflineDebounce: biz.DurationUnset, LateThreshold: biz.DurationUnset,
				DebugEnabled: true,
			}.WithDefaults(),
		},
		CreatedAt: svcNow, UpdatedAt: svcNow,
	}
}

func TestInternalServiceResolveProductConfig(t *testing.T) {
	t.Parallel()
	want := &productv1.ProductConfig{
		TenantId: svcTenant.String(), ProductId: intSvcProduct.String(), ProductKey: intSvcKey,
		State: productv1.Product_STATE_PUBLISHED, NodeType: productv1.NodeType_NODE_TYPE_GATEWAY,
		DataFormat: productv1.DataFormat_DATA_FORMAT_ALINK_JSON,
		Access: &productv1.AccessConfig{
			AuthTypes: []productv1.AuthType{productv1.AuthType_AUTH_TYPE_DEVICE_SECRET},
			DynamicRegistration: &productv1.DynamicRegistration{
				Mode: productv1.DynamicRegistration_MODE_PRE_REGISTERED,
			},
			TokenTtl: durationpb.New(24 * time.Hour), PasswordMaxTtl: durationpb.New(30 * 24 * time.Hour),
		},
		Runtime: &productv1.RuntimeConfig{
			HeartbeatInterval: durationpb.New(300 * time.Second), OfflineDebounce: durationpb.New(5 * time.Second),
			ValidationMode: productv1.RuntimeConfig_VALIDATION_MODE_STRICT, LateThreshold: durationpb.New(time.Hour),
			DebugEnabled:       true,
			OfflineQueuePolicy: productv1.RuntimeConfig_OFFLINE_QUEUE_POLICY_DROP_OLDEST,
		},
		TopicClasses: []*productv1.TopicClass{{
			Name: TopicClassName(intSvcProduct, intSvcClass), Path: "cmd/+", Access: productv1.TopicClass_ACCESS_SUB,
			Topic: "/" + intSvcKey + "/${deviceName}/user/cmd/+", CreateTime: timestamppb.New(svcNow),
			UpdateTime: timestamppb.New(svcNow), Etag: `"1"`,
		}},
		ThingModelVersion: 2, Revision: 9,
	}
	tests := []struct {
		name string
		req  *productv1.ResolveProductConfigRequest
	}{
		{"按 productKey", &productv1.ResolveProductConfigRequest{
			Key: &productv1.ResolveProductConfigRequest_ProductKey{ProductKey: intSvcKey},
		}},
		{"按租户与产品 ID", &productv1.ResolveProductConfigRequest{
			Key: &productv1.ResolveProductConfigRequest_Product{Product: &productv1.ProductRef{
				TenantId: svcTenant.String(), ProductId: intSvcProduct.String(),
			}},
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newInternalSvcEnv(t)
			if tt.req.GetProductKey() != "" {
				e.routes.EXPECT().ResolveProductKey(gomock.Any(), intSvcKey).
					Return(biz.ProductRoute{TenantID: svcTenant, ProductID: intSvcProduct}, nil)
			}
			e.products.EXPECT().GetProduct(gomock.Any(), svcTenant, intSvcProduct, biz.LockNone).Return(intSvcRow(), nil)
			e.classes.EXPECT().ListTopicClasses(gomock.Any(), svcTenant, intSvcProduct).Return([]*biz.TopicClass{{
				ID: intSvcClass, TenantID: svcTenant, ProductID: intSvcProduct, Path: "cmd/+", Access: biz.TopicAccessSub,
				Revision: 1, CreatedAt: svcNow, UpdatedAt: svcNow,
			}}, nil)
			got, err := e.svc.ResolveProductConfig(e.ctx, tt.req)
			require.NoError(t, err)
			assert.Empty(t, cmpDiff(want, got))
		})
	}
}

func TestInternalServiceInvalidRef(t *testing.T) {
	t.Parallel()
	e := newInternalSvcEnv(t)
	refs := []*productv1.ProductRef{
		{TenantId: uuid.Nil.String(), ProductId: intSvcProduct.String()},
		{TenantId: svcTenant.String(), ProductId: uuid.Nil.String()},
		{TenantId: "x", ProductId: "y"},
	}
	for _, ref := range refs {
		_, err := e.svc.ResolveProductConfig(e.ctx, &productv1.ResolveProductConfigRequest{
			Key: &productv1.ResolveProductConfigRequest_Product{Product: ref},
		})
		assert.Equal(t, "PRODUCT_NOT_FOUND", errorx.ReasonOf(err))
		_, err = e.svc.ResolveThingModel(e.ctx, &productv1.ResolveThingModelRequest{Product: ref})
		assert.Equal(t, "PRODUCT_NOT_FOUND", errorx.ReasonOf(err))
		_, err = e.svc.ResolveStorageSchema(e.ctx, &productv1.ResolveStorageSchemaRequest{Product: ref})
		assert.Equal(t, "PRODUCT_NOT_FOUND", errorx.ReasonOf(err))
	}
}

func TestInternalServiceResolveThingModel(t *testing.T) {
	t.Parallel()
	e := newInternalSvcEnv(t)
	ref := &productv1.ProductRef{TenantId: svcTenant.String(), ProductId: intSvcProduct.String()}
	content := []byte(`{"schema":"starling.tsl/v1"}`)
	e.products.EXPECT().GetProduct(gomock.Any(), svcTenant, intSvcProduct, biz.LockNone).Return(intSvcRow(), nil).Times(2)
	e.models.EXPECT().GetVersionByNumber(gomock.Any(), svcTenant, intSvcProduct, int64(2), true).
		Return(&biz.ThingModelVersion{
			ProductID: intSvcProduct, Version: 2, Doc: biz.ThingModelDoc{Content: content, SHA256: tsl.Digest(content)},
			CreatedAt: svcNow,
		}, nil)
	got, err := e.svc.ResolveThingModel(e.ctx, &productv1.ResolveThingModelRequest{Product: ref})
	require.NoError(t, err)
	assert.Empty(t, cmpDiff(&productv1.ResolveThingModelResponse{
		Version: 2, Content: string(content), ContentSha256: tsl.Digest(content), PublishTime: timestamppb.New(svcNow),
	}, got))

	_, err = e.svc.ResolveThingModel(e.ctx, &productv1.ResolveThingModelRequest{Product: ref, Version: 7})
	assert.Equal(t, "PRODUCT_TSL_VERSION_NOT_FOUND", errorx.ReasonOf(err))
}

func TestInternalServiceResolveStorageSchema(t *testing.T) {
	t.Parallel()
	e := newInternalSvcEnv(t)
	ref := &productv1.ProductRef{TenantId: svcTenant.String(), ProductId: intSvcProduct.String()}
	temp := tsl.Property{
		Identifier: "temp", Name: "t", AccessMode: tsl.ReadOnly, DataType: tsl.DataType{Type: tsl.TypeDouble},
	}
	v1 := &tsl.Model{Properties: []tsl.Property{temp}}
	first := planLedger(t, v1)
	p, err := first.Plan(&tsl.Model{Properties: []tsl.Property{
		temp, {Identifier: "on", Name: "o", AccessMode: tsl.ReadWrite, DataType: tsl.DataType{Type: tsl.TypeBool}},
	}}, tsl.PlanOptions{Previous: v1})
	require.NoError(t, err)
	require.Empty(t, p.Errors())
	e.products.EXPECT().GetProduct(gomock.Any(), svcTenant, intSvcProduct, biz.LockNone).Return(intSvcRow(), nil).Times(2)
	e.models.EXPECT().GetLedger(gomock.Any(), svcTenant, intSvcProduct).Return(p.Next, nil)
	got, err := e.svc.ResolveStorageSchema(e.ctx, &productv1.ResolveStorageSchemaRequest{Product: ref})
	require.NoError(t, err)
	assert.Empty(t, cmpDiff(StorageSchemaFromLedger(p.Next), got), "与 tsl.published 载荷使用同一转换")
	assert.Len(t, got.GetColumns(), 2)

	boom := errors.New("boom")
	e.models.EXPECT().GetLedger(gomock.Any(), svcTenant, intSvcProduct).Return(nil, boom)
	_, err = e.svc.ResolveStorageSchema(e.ctx, &productv1.ResolveStorageSchemaRequest{Product: ref})
	require.ErrorIs(t, err, boom)
}

func TestInternalServiceVerifyProductSignature(t *testing.T) {
	t.Parallel()
	const secret = "DocsOnlyProductSecretNotReal0001"
	sealed := biz.SealedSecret{Cipher: []byte("ct"), KeyVersion: 1}
	in := biz.SignatureInput{ProductKey: intSvcKey, DeviceName: "dev-0002", ET: "1893456000", Nonce: "Qm9vdHN0cmFw0001"}
	req := func(sign string) *productv1.VerifyProductSignatureRequest {
		return &productv1.VerifyProductSignatureRequest{
			ProductKey: in.ProductKey, DeviceName: in.DeviceName, Et: in.ET, Nonce: in.Nonce, Signature: sign,
		}
	}
	enabled := intSvcRow()
	enabled.Access.DynamicRegistration = biz.DynamicRegistration{Enabled: true, Mode: biz.RegistrationAutoCreate}
	tests := []struct {
		name    string
		product *biz.Product
		sign    string
		metric  string
		want    *productv1.VerifyProductSignatureResponse
		reason  string
	}{
		{
			name: "有效", product: enabled, sign: biz.RegisterSignature(secret, in), metric: biz.SignatureResultValid,
			want: &productv1.VerifyProductSignatureResponse{
				Valid: true, TenantId: svcTenant.String(), ProductId: intSvcProduct.String(), Revision: 9,
				DynamicRegistration: &productv1.DynamicRegistration{
					Enabled: true, Mode: productv1.DynamicRegistration_MODE_AUTO_CREATE,
				},
			},
		},
		{
			name: "签名错误时其余字段为空", product: enabled, sign: biz.RegisterSignature("other", in),
			metric: biz.SignatureResultInvalid, want: &productv1.VerifyProductSignatureResponse{},
		},
		{
			name: "未开启动态注册", product: intSvcRow(), sign: biz.RegisterSignature(secret, in),
			metric: biz.SignatureResultDisabled, reason: "PRODUCT_DYNAMIC_REGISTRATION_DISABLED",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newInternalSvcEnv(t)
			e.routes.EXPECT().ResolveProductKey(gomock.Any(), intSvcKey).
				Return(biz.ProductRoute{TenantID: svcTenant, ProductID: intSvcProduct}, nil)
			e.products.EXPECT().GetProduct(gomock.Any(), svcTenant, intSvcProduct, biz.LockNone).Return(tt.product, nil)
			e.products.EXPECT().GetSecret(gomock.Any(), svcTenant, intSvcProduct).Return(sealed, nil)
			e.secrets.EXPECT().Open(gomock.Any(), svcTenant, intSvcProduct, sealed).Return(secret, nil)
			e.metrics.EXPECT().SignatureVerified(tt.metric)
			got, err := e.svc.VerifyProductSignature(e.ctx, req(tt.sign))
			if tt.reason != "" {
				assert.Equal(t, tt.reason, errorx.ReasonOf(err))
				return
			}
			require.NoError(t, err)
			assert.Empty(t, cmpDiff(tt.want, got))
		})
	}
}
