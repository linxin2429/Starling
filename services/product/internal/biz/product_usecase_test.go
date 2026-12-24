package biz_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

var (
	productID   = uuid.MustParse("0193a1b2-0000-7000-8000-000000000001") // seqIDs 的第一个 ID
	sourceID    = uuid.MustParse("0193a1b2-0000-7000-8000-0000000000aa")
	categoryID  = uuid.MustParse("00000000-0000-7000-8100-000000000002")
	sealed      = biz.SealedSecret{Cipher: []byte("cipher"), KeyVersion: 1}
	templateDoc = biz.ThingModelDoc{Content: []byte(`{"schema":"starling.tsl/v1","properties":[]}`), SHA256: "x"}
	errBoom     = errors.New("boom")
)

func emptyDoc(t *testing.T) biz.ThingModelDoc {
	t.Helper()
	doc, err := biz.EmptyThingModel()
	require.NoError(t, err)
	return doc
}

// expectChanged 断言发布一条 product.changed。
func (e *productEnv) expectChanged(change biz.ProductChange, revision int64) *gomock.Call {
	return e.events.EXPECT().Publish(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, evs ...biz.Event) error {
			if len(evs) != 1 {
				return errors.New("期望一条事件")
			}
			pc, ok := evs[0].Payload.(biz.ProductChanged)
			if !ok || pc.Change != change || pc.Revision != revision || evs[0].AggregateVersion != revision ||
				evs[0].TenantID != testTenant {
				return errors.New("product.changed 不符合预期")
			}
			return nil
		})
}

// expectAudit 断言写入一条产品审计（动作 action）。
func (e *productEnv) expectAudit(action string, check func(biz.AuditEntry)) *gomock.Call {
	return e.auditor.EXPECT().Record(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, entries ...biz.AuditEntry) error {
			if len(entries) != 1 || entries[0].Entity != "product" || entries[0].Action != action ||
				entries[0].TenantID != testTenant || entries[0].ResourceType != biz.ProductResourceType {
				return errors.New("审计不符合预期")
			}
			if check != nil {
				check(entries[0])
			}
			return nil
		})
}

func TestProductCreate(t *testing.T) {
	t.Parallel()
	t.Run("按 D6 的顺序写入并补齐默认值", func(t *testing.T) {
		t.Parallel()
		e := newProductEnv(t)
		doc := emptyDoc(t)
		var inserted *biz.Product
		gomock.InOrder(
			e.secrets.EXPECT().Generate().Return("S"),
			e.secrets.EXPECT().Seal(gomock.Any(), testTenant, productID, "S").Return(sealed, nil),
			e.routes.EXPECT().AllocateKey(gomock.Any(), testTenant, productID).Return("k1", nil),
			e.products.EXPECT().InsertProduct(gomock.Any(), gomock.Any(), sealed).DoAndReturn(
				func(_ context.Context, p *biz.Product, _ biz.SealedSecret) (*biz.Product, error) {
					inserted = p
					return p, nil
				}),
			e.init.EXPECT().InitThingModel(gomock.Any(), testTenant, productID, doc).Return(nil),
			e.expectChanged(biz.ChangeCreated, 1),
			e.expectAudit("created", nil),
			e.usage.EXPECT().AddProduct(gomock.Any(), testTenant, biz.ProductOverheadBytes+int64(len(doc.Content)),
				e.quota).Return(nil),
		)
		got, err := e.uc.Create(e.ctx, biz.CreateProductInput{
			TenantID: testTenant, Settings: unsetSettings("温控器"), NodeType: biz.NodeDirect,
		})
		require.NoError(t, err)
		assert.Same(t, inserted, got)
		assert.Equal(t, storedProduct(productID).ProductSettings, got.ProductSettings, "配置默认值已落库")
		assert.Equal(t, "k1", got.ProductKey)
		assert.Equal(t, biz.DataFormatAlinkJSON, got.DataFormat)
		assert.Equal(t, biz.ProductDeveloping, got.State)
		assert.Equal(t, int64(1), got.Revision)
		assert.Equal(t, []string{"tx:" + testTenant.String()}, e.txCalls)
	})

	t.Run("以品类标准模板初始化草稿", func(t *testing.T) {
		t.Parallel()
		e := newProductEnv(t)
		e.secrets.EXPECT().Generate().Return("S")
		e.secrets.EXPECT().Seal(gomock.Any(), testTenant, productID, "S").Return(sealed, nil)
		e.categories.EXPECT().GetCategory(gomock.Any(), categoryID, biz.LockNone).
			Return(&biz.Category{ID: categoryID, Template: &templateDoc}, nil)
		e.routes.EXPECT().AllocateKey(gomock.Any(), testTenant, productID).Return("k1", nil)
		e.products.EXPECT().InsertProduct(gomock.Any(), gomock.Any(), sealed).DoAndReturn(
			func(_ context.Context, p *biz.Product, _ biz.SealedSecret) (*biz.Product, error) {
				assert.Equal(t, categoryID, p.CategoryID)
				return p, nil
			})
		e.init.EXPECT().InitThingModel(gomock.Any(), testTenant, productID, templateDoc).Return(nil)
		e.expectChanged(biz.ChangeCreated, 1)
		e.expectAudit("created", nil)
		e.usage.EXPECT().AddProduct(gomock.Any(), testTenant, biz.ProductOverheadBytes+int64(len(templateDoc.Content)),
			e.quota).Return(nil)
		_, err := e.uc.Create(e.ctx, biz.CreateProductInput{
			TenantID: testTenant, Settings: unsetSettings("p"), NodeType: biz.NodeGateway, CategoryID: categoryID,
		})
		require.NoError(t, err)
	})

	t.Run("品类没有模板时为空草稿", func(t *testing.T) {
		t.Parallel()
		e := newProductEnv(t)
		e.secrets.EXPECT().Generate().Return("S")
		e.secrets.EXPECT().Seal(gomock.Any(), testTenant, productID, "S").Return(sealed, nil)
		e.categories.EXPECT().GetCategory(gomock.Any(), categoryID, biz.LockNone).Return(&biz.Category{}, nil)
		e.routes.EXPECT().AllocateKey(gomock.Any(), gomock.Any(), gomock.Any()).Return("k1", nil)
		e.products.EXPECT().InsertProduct(gomock.Any(), gomock.Any(), sealed).DoAndReturn(
			func(_ context.Context, p *biz.Product, _ biz.SealedSecret) (*biz.Product, error) { return p, nil })
		e.init.EXPECT().InitThingModel(gomock.Any(), testTenant, productID, emptyDoc(t)).Return(nil)
		e.expectChanged(biz.ChangeCreated, 1)
		e.expectAudit("created", nil)
		e.usage.EXPECT().AddProduct(gomock.Any(), testTenant, gomock.Any(), e.quota).Return(nil)
		_, err := e.uc.Create(e.ctx, biz.CreateProductInput{
			TenantID: testTenant, Settings: unsetSettings("p"), NodeType: biz.NodeGateway, CategoryID: categoryID,
		})
		require.NoError(t, err)
	})
}

func TestProductCreateFailures(t *testing.T) {
	t.Parallel()
	valid := func() biz.CreateProductInput {
		return biz.CreateProductInput{TenantID: testTenant, Settings: unsetSettings("p"), NodeType: biz.NodeDirect}
	}
	tests := []struct {
		name   string
		mutate func(in *biz.CreateProductInput)
		setup  func(e *productEnv)
		want   error
		field  string
	}{
		{
			name: "缺少显示名", mutate: func(in *biz.CreateProductInput) { in.Settings.DisplayName = "" },
			want: errorx.InvalidArgument(errorx.ReasonInvalidArgument, ""), field: "field.product.display_name",
		},
		{
			name: "缺少节点类型", mutate: func(in *biz.CreateProductInput) { in.NodeType = "" },
			want: errorx.InvalidArgument(errorx.ReasonInvalidArgument, ""), field: "field.product.node_type",
		},
		{name: "跨字段规则", mutate: func(in *biz.CreateProductInput) {
			in.NodeType = biz.NodeSubDevice
			in.Settings.Access.AuthTypes = []biz.AuthType{biz.AuthX509}
		}, want: biz.ErrProductConfigInvalid},
		{name: "加密失败", setup: func(e *productEnv) {
			e.secrets.EXPECT().Generate().Return("S")
			e.secrets.EXPECT().Seal(gomock.Any(), gomock.Any(), gomock.Any(), "S").Return(biz.SealedSecret{}, errBoom)
		}, want: errBoom},
		{
			name: "品类不存在", mutate: func(in *biz.CreateProductInput) { in.CategoryID = categoryID },
			setup: func(e *productEnv) {
				e.secrets.EXPECT().Generate().Return("S")
				e.secrets.EXPECT().Seal(gomock.Any(), gomock.Any(), gomock.Any(), "S").Return(sealed, nil)
				e.categories.EXPECT().GetCategory(gomock.Any(), categoryID, biz.LockNone).Return(nil, biz.ErrCategoryNotFound)
			}, want: biz.ErrCategoryNotFound,
		},
		{name: "超过产品数配额", setup: func(e *productEnv) {
			e.secrets.EXPECT().Generate().Return("S")
			e.secrets.EXPECT().Seal(gomock.Any(), gomock.Any(), gomock.Any(), "S").Return(sealed, nil)
			e.routes.EXPECT().AllocateKey(gomock.Any(), gomock.Any(), gomock.Any()).Return("k1", nil)
			e.products.EXPECT().InsertProduct(gomock.Any(), gomock.Any(), sealed).DoAndReturn(
				func(_ context.Context, p *biz.Product, _ biz.SealedSecret) (*biz.Product, error) { return p, nil })
			e.init.EXPECT().InitThingModel(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).Return(nil)
			e.expectChanged(biz.ChangeCreated, 1)
			e.expectAudit("created", nil)
			e.usage.EXPECT().AddProduct(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
				Return(biz.QuotaExceeded(biz.QuotaProductsPerTenant))
		}, want: biz.ErrQuotaExceeded},
		{name: "productKey 分配失败", setup: func(e *productEnv) {
			e.secrets.EXPECT().Generate().Return("S")
			e.secrets.EXPECT().Seal(gomock.Any(), gomock.Any(), gomock.Any(), "S").Return(sealed, nil)
			e.routes.EXPECT().AllocateKey(gomock.Any(), gomock.Any(), gomock.Any()).Return("", errBoom)
		}, want: errBoom},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newProductEnv(t)
			in := valid()
			if tt.mutate != nil {
				tt.mutate(&in)
			}
			if tt.setup != nil {
				tt.setup(e)
			}
			got, err := e.uc.Create(e.ctx, in)
			require.ErrorIs(t, err, tt.want)
			assert.Nil(t, got)
			if tt.field != "" {
				assert.Contains(t, errorx.From(err).Metadata(), tt.field)
			}
		})
	}
}

func TestProductCopy(t *testing.T) {
	t.Parallel()
	t.Run("复制配置、草稿与 Topic 类", func(t *testing.T) {
		t.Parallel()
		e := newProductEnv(t)
		src := storedProduct(sourceID)
		src.CategoryID, src.NodeType, src.DataFormat = categoryID, biz.NodeGateway, biz.DataFormatRaw
		src.State, src.ThingModelVersion, src.Description = biz.ProductPublished, 4, "源描述"
		src.Access.JITPEnabled, src.Access.AuthTypes = true, []biz.AuthType{biz.AuthX509}
		gomock.InOrder(
			e.secrets.EXPECT().Generate().Return("S"),
			e.secrets.EXPECT().Seal(gomock.Any(), testTenant, productID, "S").Return(sealed, nil),
			e.products.EXPECT().GetProduct(gomock.Any(), testTenant, sourceID, biz.LockShare).Return(src, nil),
			e.routes.EXPECT().AllocateKey(gomock.Any(), testTenant, productID).Return("k2", nil),
			e.products.EXPECT().InsertProduct(gomock.Any(), gomock.Any(), sealed).DoAndReturn(
				func(_ context.Context, p *biz.Product, _ biz.SealedSecret) (*biz.Product, error) { return p, nil }),
			e.init.EXPECT().CopyFromProduct(gomock.Any(), testTenant, sourceID, productID).Return(int64(100), nil),
			e.expectChanged(biz.ChangeCreated, 1),
			e.expectAudit("copied", func(en biz.AuditEntry) {
				assert.Nil(t, en.Old, "复制是创建，旧值为空")
				assert.NotNil(t, en.New)
				assert.Equal(t, []string{biz.CopySourceField + biz.ProductResourceName(sourceID)}, en.ChangedFields,
					"changed_fields 标明复制来源")
			}),
			e.usage.EXPECT().AddProduct(gomock.Any(), testTenant, biz.ProductOverheadBytes+100, e.quota).Return(nil),
		)
		got, err := e.uc.Copy(e.ctx, biz.CopyProductInput{TenantID: testTenant, SourceID: sourceID, DisplayName: "副本"})
		require.NoError(t, err)
		assert.Equal(t, "副本", got.DisplayName)
		assert.Empty(t, got.Description)
		assert.Equal(t, src.Access, got.Access)
		assert.Equal(t, src.Runtime, got.Runtime)
		assert.Equal(t, categoryID, got.CategoryID)
		assert.Equal(t, biz.NodeGateway, got.NodeType)
		assert.Equal(t, biz.DataFormatRaw, got.DataFormat)
		assert.Equal(t, biz.ProductDeveloping, got.State, "副本为开发中")
		assert.Zero(t, got.ThingModelVersion, "不复制已发布版本")
	})

	t.Run("源产品不存在", func(t *testing.T) {
		t.Parallel()
		e := newProductEnv(t)
		e.secrets.EXPECT().Generate().Return("S")
		e.secrets.EXPECT().Seal(gomock.Any(), gomock.Any(), gomock.Any(), "S").Return(sealed, nil)
		e.products.EXPECT().GetProduct(gomock.Any(), testTenant, sourceID, biz.LockShare).
			Return(nil, biz.ErrProductNotFound)
		_, err := e.uc.Copy(e.ctx, biz.CopyProductInput{TenantID: testTenant, SourceID: sourceID, DisplayName: "副本"})
		require.ErrorIs(t, err, biz.ErrProductNotFound)
	})

	t.Run("显示名为空", func(t *testing.T) {
		t.Parallel()
		e := newProductEnv(t)
		_, err := e.uc.Copy(e.ctx, biz.CopyProductInput{TenantID: testTenant, SourceID: sourceID})
		require.Error(t, err)
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	})
}

func TestProductUpdate(t *testing.T) {
	t.Parallel()
	debug := unsetSettings("温控器")
	debug.Runtime.DebugEnabled = true
	ttl := unsetSettings("温控器")
	ttl.Access.TokenTTL = time.Hour
	jitp := unsetSettings("温控器")
	jitp.Access.JITPEnabled = true

	tests := []struct {
		name      string
		published bool
		expected  int64
		fields    []string
		values    biz.ProductSettings
		wantErr   error
		wantField string
		// wantWrite 非空时期望写库，并核对写入的取值
		wantWrite func(t *testing.T, p *biz.Product)
	}{
		{
			name: "只带一个运行配置叶子时兄弟字段不变", fields: []string{biz.FieldDebugEnabled}, values: debug,
			wantWrite: func(t *testing.T, p *biz.Product) {
				want := storedProduct(productID).ProductSettings
				want.Runtime.DebugEnabled = true
				assert.Equal(t, want, p.ProductSettings)
			},
		},
		{
			name: "合并后无变化时幂等返回", fields: []string{biz.FieldDisplayName, biz.FieldOfflineDebounce},
			values: unsetSettings("温控器"),
		},
		{
			name: "已发布产品修改接入配置被拒", published: true, fields: []string{biz.FieldTokenTTL}, values: ttl,
			wantErr: biz.ErrProductPublishedImmutable, wantField: biz.FieldTokenTTL,
		},
		{
			name: "已发布产品提供与当前相同的接入叶子", published: true, fields: biz.SettingLeaves("access"),
			values: unsetSettings("温控器"),
		},
		{
			name: "已发布产品可改运行配置", published: true, fields: []string{biz.FieldDebugEnabled}, values: debug,
			wantWrite: func(t *testing.T, p *biz.Product) { assert.True(t, p.Runtime.DebugEnabled) },
		},
		{
			name: "跨字段规则", fields: []string{biz.FieldJITPEnabled}, values: jitp,
			wantErr: biz.ErrProductConfigInvalid, wantField: biz.FieldJITPEnabled,
		},
		{name: "etag 不匹配", expected: 2, fields: []string{biz.FieldDebugEnabled}, values: debug, wantErr: biz.ErrConflict},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newProductEnv(t)
			cur := storedProduct(productID)
			if tt.published {
				cur.State, cur.ThingModelVersion = biz.ProductPublished, 1
			}
			e.products.EXPECT().GetProduct(gomock.Any(), testTenant, productID, biz.LockUpdate).Return(cur, nil)
			if tt.wantWrite != nil {
				e.products.EXPECT().UpdateProduct(gomock.Any(), gomock.Any()).DoAndReturn(
					func(_ context.Context, p *biz.Product) (*biz.Product, error) {
						tt.wantWrite(t, p)
						out := *p
						out.Revision++
						return &out, nil
					})
				e.expectChanged(biz.ChangeUpdated, 4)
				e.expectAudit("updated", func(en biz.AuditEntry) { assert.Same(t, cur, en.Old) })
			}
			got, err := e.uc.Update(e.ctx, biz.UpdateProductInput{
				TenantID: testTenant, ID: productID, ExpectedRevision: tt.expected, Fields: tt.fields, Values: tt.values,
			})
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				if tt.wantField != "" {
					assert.Equal(t, tt.wantField, errorx.From(err).Metadata()["field"])
				}
				return
			}
			require.NoError(t, err)
			if tt.wantWrite == nil {
				assert.Same(t, cur, got, "无变化时返回当前产品")
			}
		})
	}

	t.Run("掩码中的显示名为空", func(t *testing.T) {
		t.Parallel()
		e := newProductEnv(t)
		_, err := e.uc.Update(e.ctx, biz.UpdateProductInput{
			TenantID: testTenant, ID: productID, Fields: []string{biz.FieldDisplayName}, Values: unsetSettings(""),
		})
		assert.Equal(t, errorx.CodeInvalidArgument, errorx.CodeOf(err))
	})
}

func TestProductPublishState(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		publish   bool
		state     biz.ProductState
		tmv       int64
		wantErr   error
		wantWrite bool
	}{
		{name: "没有已发布的物模型不能发布", publish: true, state: biz.ProductDeveloping, wantErr: biz.ErrProductNotPublishable},
		{name: "发布", publish: true, state: biz.ProductDeveloping, tmv: 2, wantWrite: true},
		{name: "已发布时幂等", publish: true, state: biz.ProductPublished, tmv: 2},
		{name: "撤销发布", state: biz.ProductPublished, tmv: 2, wantWrite: true},
		{name: "开发中撤销发布幂等", state: biz.ProductDeveloping},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newProductEnv(t)
			cur := storedProduct(productID)
			cur.State, cur.ThingModelVersion = tt.state, tt.tmv
			if tt.state == biz.ProductPublished {
				published := testNow.Add(-time.Hour)
				cur.PublishTime = &published
			}
			e.products.EXPECT().GetProduct(gomock.Any(), testTenant, productID, biz.LockUpdate).Return(cur, nil)
			action := "unpublished"
			if tt.publish {
				action = "published"
			}
			if tt.wantWrite {
				e.products.EXPECT().UpdateProduct(gomock.Any(), gomock.Any()).DoAndReturn(
					func(_ context.Context, p *biz.Product) (*biz.Product, error) {
						if tt.publish {
							assert.Equal(t, biz.ProductPublished, p.State)
							require.NotNil(t, p.PublishTime)
							assert.Equal(t, testNow, *p.PublishTime)
						} else {
							assert.Equal(t, biz.ProductDeveloping, p.State)
							assert.Nil(t, p.PublishTime)
						}
						out := *p
						out.Revision++
						return &out, nil
					})
				e.expectChanged(biz.ChangeStateChanged, 4)
				e.expectAudit(action, nil)
			}
			fn := e.uc.Unpublish
			if tt.publish {
				fn = e.uc.Publish
			}
			got, err := fn(e.ctx, testTenant, productID, 0)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Equal(t, map[string]string{
					"product_id": productID.String(), "rule": "thing_model_not_published",
				}, errorx.From(err).Metadata())
				return
			}
			require.NoError(t, err)
			if !tt.wantWrite {
				assert.Same(t, cur, got)
			}
		})
	}
}

func TestProductDelete(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		state   biz.ProductState
		etag    int64
		devices int64
		devErr  error
		wantErr error
	}{
		{name: "已发布不能删除", state: biz.ProductPublished, wantErr: biz.ErrProductPublishedImmutable},
		{name: "etag 不匹配", state: biz.ProductDeveloping, etag: 9, wantErr: biz.ErrConflict},
		{name: "仍有设备", state: biz.ProductDeveloping, devices: 2, wantErr: biz.ErrProductHasDevices},
		{name: "device 不可达", state: biz.ProductDeveloping, devErr: biz.ErrUnavailable, wantErr: biz.ErrUnavailable},
		{name: "删除", state: biz.ProductDeveloping, etag: 3},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newProductEnv(t)
			cur := storedProduct(productID)
			cur.State = tt.state
			e.products.EXPECT().GetProduct(gomock.Any(), testTenant, productID, biz.LockNone).Return(cur, nil)
			if tt.state == biz.ProductDeveloping && tt.etag != 9 {
				e.devices.EXPECT().CountProductDevices(gomock.Any(), testTenant, productID).Return(tt.devices, tt.devErr)
			}
			if tt.wantErr == nil {
				deleted := *cur
				deleted.Revision, deleted.UpdatedAt = 4, testNow.Add(time.Minute)
				gomock.InOrder(
					e.products.EXPECT().GetProduct(gomock.Any(), testTenant, productID, biz.LockUpdate).Return(cur, nil),
					e.products.EXPECT().SoftDeleteProduct(gomock.Any(), testTenant, productID).Return(&deleted, nil),
					e.routes.EXPECT().TombstoneRoute(gomock.Any(), testTenant, productID).Return(nil),
					e.events.EXPECT().Publish(gomock.Any(), biz.Event{
						TenantID: testTenant, AggregateID: productID.String(), AggregateVersion: 4,
						Payload: biz.ProductDeleted{ProductKey: cur.ProductKey, DeleteTime: deleted.UpdatedAt},
					}).Return(nil),
					e.expectChanged(biz.ChangeDeleted, 4),
					e.expectAudit("deleted", func(en biz.AuditEntry) { assert.Same(t, cur, en.Old) }),
					e.usage.EXPECT().RemoveProduct(gomock.Any(), testTenant).Return(nil),
				)
			}
			err := e.uc.Delete(e.ctx, testTenant, productID, tt.etag)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
		})
	}

	t.Run("事务内复核发现已发布", func(t *testing.T) {
		t.Parallel()
		e := newProductEnv(t)
		cur := storedProduct(productID)
		published := *cur
		published.State = biz.ProductPublished
		e.products.EXPECT().GetProduct(gomock.Any(), testTenant, productID, biz.LockNone).Return(cur, nil)
		e.devices.EXPECT().CountProductDevices(gomock.Any(), testTenant, productID).Return(int64(0), nil)
		e.products.EXPECT().GetProduct(gomock.Any(), testTenant, productID, biz.LockUpdate).Return(&published, nil)
		require.ErrorIs(t, e.uc.Delete(e.ctx, testTenant, productID, 0), biz.ErrProductPublishedImmutable)
	})
}

func TestProductResetSecret(t *testing.T) {
	t.Parallel()
	t.Run("重置", func(t *testing.T) {
		t.Parallel()
		e := newProductEnv(t)
		cur := storedProduct(productID)
		updated := *cur
		updated.Revision = 4
		gomock.InOrder(
			e.secrets.EXPECT().Generate().Return("NEW"),
			e.secrets.EXPECT().Seal(gomock.Any(), testTenant, productID, "NEW").Return(sealed, nil),
			e.products.EXPECT().GetProduct(gomock.Any(), testTenant, productID, biz.LockUpdate).Return(cur, nil),
			e.products.EXPECT().UpdateSecret(gomock.Any(), testTenant, productID, sealed).Return(&updated, nil),
			e.expectChanged(biz.ChangeSecretReset, 4),
			e.expectAudit("secret_reset", func(en biz.AuditEntry) {
				assert.Equal(t, []string{"product_secret"}, en.ChangedFields)
				assert.Nil(t, en.Old)
				assert.Nil(t, en.New)
			}),
			e.metrics.EXPECT().SecretOperation("reset"),
		)
		secret, err := e.uc.ResetSecret(e.ctx, testTenant, productID, 3)
		require.NoError(t, err)
		assert.Equal(t, "NEW", secret)
	})

	t.Run("加密失败", func(t *testing.T) {
		t.Parallel()
		e := newProductEnv(t)
		e.secrets.EXPECT().Generate().Return("NEW")
		e.secrets.EXPECT().Seal(gomock.Any(), testTenant, productID, "NEW").Return(biz.SealedSecret{}, errBoom)
		secret, err := e.uc.ResetSecret(e.ctx, testTenant, productID, 0)
		require.ErrorIs(t, err, errBoom)
		assert.Empty(t, secret)
	})

	t.Run("etag 不匹配", func(t *testing.T) {
		t.Parallel()
		e := newProductEnv(t)
		e.secrets.EXPECT().Generate().Return("NEW")
		e.secrets.EXPECT().Seal(gomock.Any(), testTenant, productID, "NEW").Return(sealed, nil)
		e.products.EXPECT().GetProduct(gomock.Any(), testTenant, productID, biz.LockUpdate).
			Return(storedProduct(productID), nil)
		secret, err := e.uc.ResetSecret(e.ctx, testTenant, productID, 7)
		require.ErrorIs(t, err, biz.ErrConflict)
		assert.Empty(t, secret)
	})
}

func TestProductRevealSecret(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		getErr   error
		openErr  error
		auditErr error
		wantErr  error
	}{
		{name: "查看", wantErr: nil},
		{name: "产品不存在", getErr: biz.ErrProductNotFound, wantErr: biz.ErrProductNotFound},
		{name: "解密失败时不写审计", openErr: errBoom, wantErr: biz.ErrUnavailable},
		{name: "审计写入失败时返回 UNAVAILABLE 且不返回明文", auditErr: errBoom, wantErr: biz.ErrUnavailable},
		{
			name: "审计提交失败（非连接错误）也返回 UNAVAILABLE", auditErr: errorx.Internal(errorx.ReasonInternal, "提交失败"),
			wantErr: biz.ErrUnavailable,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newProductEnv(t)
			e.products.EXPECT().GetSecret(gomock.Any(), testTenant, productID).Return(sealed, tt.getErr)
			if tt.getErr == nil {
				e.secrets.EXPECT().Open(gomock.Any(), testTenant, productID, sealed).Return("PLAIN", tt.openErr)
			}
			if tt.getErr == nil && tt.openErr == nil {
				e.auditor.EXPECT().Record(gomock.Any(), gomock.Any()).DoAndReturn(
					func(_ context.Context, entries ...biz.AuditEntry) error {
						assert.Equal(t, "secret_revealed", entries[0].Action)
						assert.Equal(t, biz.ProductResourceName(productID), entries[0].ResourceName)
						return tt.auditErr
					})
			}
			if tt.wantErr == nil {
				e.metrics.EXPECT().SecretOperation("reveal")
			}
			secret, err := e.uc.RevealSecret(e.ctx, testTenant, productID)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				if tt.auditErr != nil {
					assert.Equal(t, errorx.CodeUnavailable, errorx.CodeOf(err), "审计无法提交时返回 UNAVAILABLE")
					require.ErrorIs(t, err, tt.auditErr, "保留底层原因")
				}
				assert.Empty(t, secret, "失败时不返回明文")
				return
			}
			require.NoError(t, err)
			assert.Equal(t, "PLAIN", secret)
			assert.Equal(t, []string{"snapshot:" + testTenant.String(), "tx:" + testTenant.String()}, e.txCalls,
				"先只读事务读密文，事务外解密，再在事务内写审计")
		})
	}
}

func TestProductGetAndList(t *testing.T) {
	t.Parallel()
	e := newProductEnv(t)
	p := storedProduct(productID)
	e.products.EXPECT().GetProduct(gomock.Any(), testTenant, productID, biz.LockNone).Return(p, nil)
	got, err := e.uc.Get(e.ctx, testTenant, productID)
	require.NoError(t, err)
	assert.Same(t, p, got)

	q := listing.Query{Filter: []listing.FilterCondition{{Field: "state", Op: listing.OpEq, Value: "STATE_PUBLISHED"}}}
	e.products.EXPECT().ListProducts(gomock.Any(), testTenant, q).Return([]*biz.Product{p}, nil)
	e.products.EXPECT().CountProducts(gomock.Any(), testTenant, q.Filter).Return(int64(7), nil)
	list, err := e.uc.List(e.ctx, testTenant, q)
	require.NoError(t, err)
	assert.Equal(t, int64(7), list.Total)
	assert.Len(t, list.Products, 1)

	e.products.EXPECT().ListProducts(gomock.Any(), testTenant, q).Return(nil, errBoom)
	_, err = e.uc.List(e.ctx, testTenant, q)
	require.ErrorIs(t, err, errBoom)
}
