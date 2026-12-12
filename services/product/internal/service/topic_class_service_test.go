package service

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/types/known/fieldmaskpb"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/aip"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/services/product/internal/biz"
	"github.com/linxin2429/Starling/services/product/internal/biz/mock"
)

var (
	tcSvcProduct = uuid.MustParse("0193a1b2-0000-7000-8000-0000000000cc")
	tcSvcID      = uuid.MustParse("0193a1b2-0000-7000-8000-000000000001") // fixedIDs 的第一个 ID
)

type topicClassSvcEnv struct {
	products *mock.MockProductRepo
	repo     *mock.MockTopicClassRepo
	svc      *TopicClassService
	ctx      context.Context
}

func newTopicClassSvcEnv(t *testing.T) *topicClassSvcEnv {
	t.Helper()
	ctrl := gomock.NewController(t)
	events, auditor := mock.NewMockEventPublisher(ctrl), mock.NewMockAuditor(ctrl)
	events.EXPECT().Publish(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	auditor.EXPECT().Record(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
	e := &topicClassSvcEnv{
		products: mock.NewMockProductRepo(ctrl), repo: mock.NewMockTopicClassRepo(ctrl), ctx: tenantCtx(svcTenant),
	}
	uc := biz.NewTopicClassUsecase(biz.TopicClassDeps{
		Tx: directTx{}, Events: events, Auditor: auditor, IDs: &fixedIDs{}, Products: e.products,
		TopicClasses: e.repo, Metrics: mock.NewMockTopicClassMetrics(ctrl),
	})
	e.svc = NewTopicClassService(uc)
	return e
}

func tcSvcProductRow() *biz.Product {
	return &biz.Product{ID: tcSvcProduct, TenantID: svcTenant, ProductKey: "a1B2c3D4e5F", State: biz.ProductDeveloping}
}

func tcSvcClass() *biz.TopicClass {
	return &biz.TopicClass{
		ID: tcSvcID, TenantID: svcTenant, ProductID: tcSvcProduct, Path: "cmd/down", Access: biz.TopicAccessSub,
		Description: "下行", Revision: 3, CreatedAt: svcNow, UpdatedAt: svcNow,
	}
}

var svcNow = time.Date(2026, 12, 6, 8, 0, 0, 0, time.UTC)

func (e *topicClassSvcEnv) expectProduct(lock biz.LockMode) {
	e.products.EXPECT().GetProduct(gomock.Any(), svcTenant, tcSvcProduct, lock).Return(tcSvcProductRow(), nil)
}

func TestTopicClassServiceRead(t *testing.T) {
	t.Parallel()
	e := newTopicClassSvcEnv(t)
	name := TopicClassName(tcSvcProduct, tcSvcID)
	e.expectProduct(biz.LockNone)
	e.repo.EXPECT().GetTopicClass(gomock.Any(), svcTenant, tcSvcProduct, tcSvcID).Return(tcSvcClass(), nil)
	got, err := e.svc.GetTopicClass(e.ctx, &productv1.GetTopicClassRequest{Name: name})
	require.NoError(t, err)
	assert.Empty(t, cmpDiff(&productv1.TopicClass{
		Name: name, Path: "cmd/down", Access: productv1.TopicClass_ACCESS_SUB, Description: "下行",
		Topic: "/a1B2c3D4e5F/${deviceName}/user/cmd/down", CreateTime: got.GetCreateTime(), UpdateTime: got.GetUpdateTime(),
		Etag: `"3"`,
	}, got))
	assert.Equal(t, svcNow, got.GetCreateTime().AsTime())

	e.expectProduct(biz.LockNone)
	e.repo.EXPECT().ListTopicClasses(gomock.Any(), svcTenant, tcSvcProduct).Return([]*biz.TopicClass{tcSvcClass()}, nil)
	list, err := e.svc.ListTopicClasses(e.ctx, &productv1.ListTopicClassesRequest{Parent: ProductName(tcSvcProduct)})
	require.NoError(t, err)
	require.Len(t, list.GetTopicClasses(), 1)
	assert.Equal(t, name, list.GetTopicClasses()[0].GetName())

	for _, bad := range []string{
		"", "products/x/topicClasses/" + tcSvcID.String(), ProductName(tcSvcProduct),
		ProductName(tcSvcProduct) + "/thingModelVersions/" + tcSvcID.String(), name + "/x",
	} {
		_, err := e.svc.GetTopicClass(e.ctx, &productv1.GetTopicClassRequest{Name: bad})
		require.ErrorIs(t, err, biz.ErrTopicClassNotFound, bad)
	}
	_, err = e.svc.ListTopicClasses(e.ctx, &productv1.ListTopicClassesRequest{Parent: "products/x"})
	require.ErrorIs(t, err, biz.ErrProductNotFound)
	_, err = e.svc.GetTopicClass(context.Background(), &productv1.GetTopicClassRequest{Name: name})
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
	_, err = e.svc.ListTopicClasses(context.Background(), &productv1.ListTopicClassesRequest{Parent: name})
	assert.Equal(t, errorx.CodeUnauthenticated, errorx.CodeOf(err))
}

func TestTopicClassServiceCreate(t *testing.T) {
	t.Parallel()
	e := newTopicClassSvcEnv(t)
	e.expectProduct(biz.LockUpdate)
	e.repo.EXPECT().CountTopicClasses(gomock.Any(), svcTenant, tcSvcProduct).Return(0, nil)
	e.repo.EXPECT().InsertTopicClass(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, c *biz.TopicClass) (*biz.TopicClass, error) {
			assert.Equal(t, biz.TopicAccessAll, c.Access)
			assert.Equal(t, "telemetry/up", c.Path)
			assert.Equal(t, "上行", c.Description)
			out := *c
			out.Revision = 1
			return &out, nil
		})
	e.repo.EXPECT().TouchProduct(gomock.Any(), svcTenant, tcSvcProduct).Return(tcSvcProductRow(), nil)
	got, err := e.svc.CreateTopicClass(e.ctx, &productv1.CreateTopicClassRequest{
		Parent: ProductName(tcSvcProduct),
		TopicClass: &productv1.TopicClass{
			Path: "telemetry/up", Access: productv1.TopicClass_ACCESS_ALL, Description: "上行",
			Name: "ignored", Topic: "ignored", Etag: "ignored",
		},
	})
	require.NoError(t, err)
	assert.Equal(t, TopicClassName(tcSvcProduct, tcSvcID), got.GetName(), "资源名由服务端生成")
	assert.Equal(t, "/a1B2c3D4e5F/${deviceName}/user/telemetry/up", got.GetTopic())
	assert.Equal(t, `"1"`, got.GetEtag())

	_, err = e.svc.CreateTopicClass(e.ctx, &productv1.CreateTopicClassRequest{
		Parent: ProductName(tcSvcProduct), TopicClass: &productv1.TopicClass{Path: "a"},
	})
	assert.Equal(t, "不能为空", errorx.From(err).Metadata()["field.topic_class.access"], "ACCESS_UNSPECIFIED 视为未提供")
	_, err = e.svc.CreateTopicClass(e.ctx, &productv1.CreateTopicClassRequest{
		Parent: "x", TopicClass: &productv1.TopicClass{Path: "a", Access: productv1.TopicClass_ACCESS_PUB},
	})
	require.ErrorIs(t, err, biz.ErrProductNotFound)
}

func TestTopicClassServiceUpdate(t *testing.T) {
	t.Parallel()
	name := TopicClassName(tcSvcProduct, tcSvcID)
	cases := []struct {
		name   string
		req    *productv1.UpdateTopicClassRequest
		access biz.TopicAccess
		desc   string
	}{
		{
			name: "省略掩码时只更新已设置的字段（path 不可修改，忽略）",
			req: &productv1.UpdateTopicClassRequest{
				TopicClass: &productv1.TopicClass{Name: name, Path: "other", Description: "新描述", Etag: `"3"`},
			},
			access: biz.TopicAccessSub, desc: "新描述",
		},
		{
			name: "显式掩码 access",
			req: &productv1.UpdateTopicClassRequest{
				TopicClass: &productv1.TopicClass{Name: name, Access: productv1.TopicClass_ACCESS_ALL, Description: "忽略"},
				UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"access"}},
			},
			access: biz.TopicAccessAll, desc: "下行",
		},
		{
			name: "* 替换全部可更新字段（描述清空）",
			req: &productv1.UpdateTopicClassRequest{
				TopicClass: &productv1.TopicClass{Name: name, Access: productv1.TopicClass_ACCESS_SUB},
				UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"*"}},
			},
			access: biz.TopicAccessSub, desc: "",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			e := newTopicClassSvcEnv(t)
			e.expectProduct(biz.LockUpdate)
			e.repo.EXPECT().GetTopicClass(gomock.Any(), svcTenant, tcSvcProduct, tcSvcID).Return(tcSvcClass(), nil)
			e.repo.EXPECT().UpdateTopicClass(gomock.Any(), gomock.Any()).DoAndReturn(
				func(_ context.Context, c *biz.TopicClass) (*biz.TopicClass, error) {
					assert.Equal(t, "cmd/down", c.Path)
					assert.Equal(t, tc.access, c.Access)
					assert.Equal(t, tc.desc, c.Description)
					out := *c
					out.Revision++
					return &out, nil
				})
			e.repo.EXPECT().TouchProduct(gomock.Any(), svcTenant, tcSvcProduct).Return(tcSvcProductRow(), nil)
			got, err := e.svc.UpdateTopicClass(e.ctx, tc.req)
			require.NoError(t, err)
			assert.Equal(t, `"4"`, got.GetEtag())
		})
	}

	t.Run("非法掩码、etag 与资源名", func(t *testing.T) {
		t.Parallel()
		e := newTopicClassSvcEnv(t)
		for _, paths := range [][]string{{"path"}, {"topic"}, {"access.x"}, {"name"}} {
			_, err := e.svc.UpdateTopicClass(e.ctx, &productv1.UpdateTopicClassRequest{
				TopicClass: &productv1.TopicClass{Name: name}, UpdateMask: &fieldmaskpb.FieldMask{Paths: paths},
			})
			assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err), paths)
		}
		_, err := e.svc.UpdateTopicClass(e.ctx, &productv1.UpdateTopicClassRequest{
			TopicClass: &productv1.TopicClass{Name: name, Etag: "bad"},
		})
		require.ErrorIs(t, err, biz.ErrConflict)
		_, err = e.svc.UpdateTopicClass(e.ctx, &productv1.UpdateTopicClassRequest{
			TopicClass: &productv1.TopicClass{Name: "products/x"},
		})
		require.ErrorIs(t, err, biz.ErrTopicClassNotFound)
	})
}

func TestTopicClassServiceDelete(t *testing.T) {
	t.Parallel()
	e := newTopicClassSvcEnv(t)
	name := TopicClassName(tcSvcProduct, tcSvcID)
	e.expectProduct(biz.LockUpdate)
	e.repo.EXPECT().GetTopicClass(gomock.Any(), svcTenant, tcSvcProduct, tcSvcID).Return(tcSvcClass(), nil)
	_, err := e.svc.DeleteTopicClass(e.ctx, &productv1.DeleteTopicClassRequest{Name: name, Etag: `"2"`})
	require.ErrorIs(t, err, biz.ErrConflict)

	e.expectProduct(biz.LockUpdate)
	e.repo.EXPECT().GetTopicClass(gomock.Any(), svcTenant, tcSvcProduct, tcSvcID).Return(tcSvcClass(), nil)
	e.repo.EXPECT().DeleteTopicClass(gomock.Any(), svcTenant, tcSvcProduct, tcSvcID).Return(nil)
	e.repo.EXPECT().TouchProduct(gomock.Any(), svcTenant, tcSvcProduct).Return(tcSvcProductRow(), nil)
	_, err = e.svc.DeleteTopicClass(e.ctx, &productv1.DeleteTopicClassRequest{Name: name, Etag: `"3"`})
	require.NoError(t, err)

	_, err = e.svc.DeleteTopicClass(e.ctx, &productv1.DeleteTopicClassRequest{Name: name, Etag: "x"})
	require.ErrorIs(t, err, biz.ErrConflict)
	_, err = e.svc.DeleteTopicClass(e.ctx, &productv1.DeleteTopicClassRequest{Name: "x"})
	require.ErrorIs(t, err, biz.ErrTopicClassNotFound)
}

// TestTopicAccessMapping 断言权限的存储值与 proto 枚举一一对应（ACCESS_UNSPECIFIED 不是有效取值）。
func TestTopicAccessMapping(t *testing.T) {
	t.Parallel()
	for v := range productv1.TopicClass_Access_name {
		access := productv1.TopicClass_Access(v)
		if access == productv1.TopicClass_ACCESS_UNSPECIFIED {
			assert.NotContains(t, topicAccessFromProto, access)
			continue
		}
		stored, ok := topicAccessFromProto[access]
		require.True(t, ok, access.String())
		assert.Equal(t, access, topicAccessToProto[stored])
		assert.Equal(t, strings.ToLower(strings.TrimPrefix(access.String(), "ACCESS_")), string(stored))
	}
	assert.Len(t, topicAccessToProto, len(topicAccessFromProto))
}

func TestRegisterTopicClassAudit(t *testing.T) {
	t.Parallel()
	c := aip.NewCodec("审计值")
	RegisterTopicClassAudit(c)
	tc := tcSvcClass()
	tc.ProductKey = "a1B2c3D4e5F"
	m, err := c.Encode(tc)
	require.NoError(t, err)
	assert.Empty(t, cmpDiff(topicClassToProto(tc), m))
}

// FuzzTopicClassParseName 断言：解析 Topic 类资源名不 panic；失败一定是 TOPIC_CLASS_NOT_FOUND；成功时输入恰为
// products/{product}/topicClasses/{topic_class} 四段，两个 ID 非空且分别等于对应段解析出的 UUID（不会错取其他段）。
func FuzzTopicClassParseName(f *testing.F) {
	for _, s := range []string{
		TopicClassName(tcSvcProduct, tcSvcID), "", "products//topicClasses/", "products/x/topicClasses/y",
		ProductName(tcSvcProduct) + "/topicClasses/" + strings.ToUpper(tcSvcID.String()),
		ProductName(tcSvcProduct) + "/thingModelVersions/" + tcSvcID.String(),
		TopicClassName(tcSvcProduct, tcSvcID) + "/", "products/" + uuid.Nil.String() + "/topicClasses/" + tcSvcID.String(),
	} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, name string) {
		pid, id, err := topicClassParseName(name)
		if err != nil {
			if !errorx.IsReason(err, biz.ErrTopicClassNotFound.Reason()) {
				t.Fatalf("错误原因不符：%v", err)
			}
			return
		}
		if pid == uuid.Nil || id == uuid.Nil {
			t.Fatalf("解析出空 ID：%q", name)
		}
		parts := strings.Split(name, "/")
		if len(parts) != 4 || parts[0] != productCollection || parts[2] != topicClassCollection {
			t.Fatalf("接受了格式不符的资源名：%q", name)
		}
		if uuid.MustParse(parts[1]) != pid || uuid.MustParse(parts[3]) != id {
			t.Fatalf("ID 与资源名中的段不对应：%q", name)
		}
	})
}
