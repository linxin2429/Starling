package data

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/crypto"
	"github.com/linxin2429/Starling/pkg/listing"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

func TestConfigCodec(t *testing.T) {
	t.Parallel()
	access := biz.AccessConfig{
		AuthTypes: []biz.AuthType{biz.AuthX509, biz.AuthPSK}, JITPEnabled: true,
		DynamicRegistration: biz.DynamicRegistration{Enabled: true, Mode: biz.RegistrationAutoCreate},
		TokenTTL:            time.Hour, PasswordMaxTTL: 3 * time.Hour,
	}
	runtime := biz.RuntimeConfig{
		HeartbeatInterval: time.Minute, OfflineDebounce: 0, ValidationMode: biz.ValidationLenient,
		LateThreshold: 2 * time.Hour, DeviceLogEnabled: true, DebugEnabled: true, NumericIDCompat: true,
		BoolAsInt: true, OfflineQueuePolicy: biz.QueueRejectNewest,
	}
	rawA, err := encodeAccess(access)
	require.NoError(t, err)
	rawR, err := encodeRuntime(runtime)
	require.NoError(t, err)
	gotA, err := decodeAccess(rawA)
	require.NoError(t, err)
	gotR, err := decodeRuntime(rawR)
	require.NoError(t, err)
	assert.Equal(t, access, gotA)
	assert.Equal(t, runtime, gotR, "offline_debounce 的 0 往返后仍为 0")

	// 旧行缺少的字段取默认值，新副本写入的未知字段忽略（PG-51）
	gotA, err = decodeAccess(`{"authTypes":["AUTH_TYPE_X509"],"futureField":{"x":1}}`)
	require.NoError(t, err)
	want := biz.AccessConfig{
		AuthTypes: []biz.AuthType{biz.AuthX509}, TokenTTL: biz.DurationUnset,
		PasswordMaxTTL: biz.DurationUnset,
	}.WithDefaults()
	assert.Equal(t, want, gotA)
	gotR, err = decodeRuntime(`{}`)
	require.NoError(t, err)
	assert.Equal(t, biz.RuntimeConfig{
		HeartbeatInterval: biz.DurationUnset, OfflineDebounce: biz.DurationUnset, LateThreshold: biz.DurationUnset,
	}.WithDefaults(), gotR)

	_, err = decodeAccess(`not json`)
	require.Error(t, err)
	_, err = decodeRuntime(`[]`)
	require.Error(t, err)
	_, err = productFromModel(&productModel{AccessConfig: "{}", RuntimeConfig: "x"})
	require.Error(t, err)
	_, err = productFromModel(&productModel{AccessConfig: "x", RuntimeConfig: "{}"})
	require.Error(t, err)
}

func TestProductModelMapping(t *testing.T) {
	t.Parallel()
	published := time.Date(2026, 12, 6, 16, 0, 0, 0, time.FixedZone("CST", 8*3600))
	p := &biz.Product{
		ID: uuid.New(), TenantID: uuid.New(), ProductKey: "a1B2c3D4e5F",
		ProductSettings: biz.ProductSettings{
			DisplayName: "n", Description: "d",
			Access: biz.AccessConfig{TokenTTL: biz.DurationUnset, PasswordMaxTTL: biz.DurationUnset}.WithDefaults(),
			Runtime: biz.RuntimeConfig{
				HeartbeatInterval: biz.DurationUnset, OfflineDebounce: biz.DurationUnset, LateThreshold: biz.DurationUnset,
			}.WithDefaults(),
		},
		NodeType: biz.NodeGateway, DataFormat: biz.DataFormatRaw, State: biz.ProductPublished,
		ThingModelVersion: 2, PublishTime: &published, Revision: 3,
	}
	row, err := productToModel(p)
	require.NoError(t, err)
	assert.Nil(t, row.CategoryID, "未指定品类存 NULL")
	assert.Equal(t, time.UTC, row.PublishTime.Location())
	back, err := productFromModel(&row)
	require.NoError(t, err)
	assert.Equal(t, p.ProductSettings, back.ProductSettings)
	assert.True(t, published.Equal(*back.PublishTime))
	assert.Equal(t, uuid.Nil, back.CategoryID)

	assert.Equal(t, int32(5), keyVersion(5))
	assert.Equal(t, int32(1<<31-1), keyVersion(1<<32-1))
	assert.Nil(t, utcPtr(nil))
	assert.Nil(t, uuidPtr(uuid.Nil))
	_, err = lockingFor(biz.LockMode(9))
	require.Error(t, err)
}

func TestEmptyLedgerConstants(t *testing.T) {
	t.Parallel()
	empty := &tsl.Ledger{}
	assert.Equal(t, empty.RowBytes(), emptyLedgerRowBytes)
	plan, err := empty.Plan(&tsl.Model{}, tsl.PlanOptions{})
	require.NoError(t, err)
	assert.Equal(t, plan.ColumnCount, emptyLedgerColumns, "与发布规划的列数同口径")
	raw, err := json.Marshal(empty)
	require.NoError(t, err)
	_, err = tsl.UnmarshalLedger(raw)
	require.NoError(t, err)
}

func TestCategoryModelMapping(t *testing.T) {
	t.Parallel()
	doc := `{"schema":"starling.tsl/v1"}`
	sum := tsl.Digest([]byte(doc))
	c, err := categoryFromModel(&categoryModel{ThingModel: &doc, ThingModelSHA256: &sum})
	require.NoError(t, err)
	assert.Equal(t, []byte(doc), c.Template.Content)
	bad := "0" + sum[1:]
	_, err = categoryFromModel(&categoryModel{ThingModel: &doc, ThingModelSHA256: &bad})
	require.ErrorContains(t, err, "摘要不一致", "摘要不一致说明数据损坏")
	_, err = categoryFromModel(&categoryModel{ThingModel: &doc})
	require.Error(t, err)
	content, s := templateColumns(nil)
	assert.Nil(t, content)
	assert.Nil(t, s)
}

// TestReposRequireTx 覆盖仓储在事务外被调用（编程错误）时返回 errNotInTx。
func TestReposRequireTx(t *testing.T) {
	t.Parallel()
	d, _ := newFakeData(t)
	ctx, id := context.Background(), uuid.New()
	products, categories := NewProductRepo(d), NewCategoryRepo(d)
	routes, usage, init := NewRouteRepo(d, nil), NewUsageRepo(d, nil), NewProductInitRepo(d)
	calls := map[string]func() error{
		"GetProduct":    func() error { _, err := products.GetProduct(ctx, id, id, biz.LockNone); return err },
		"ListProducts":  func() error { _, err := products.ListProducts(ctx, id, listing.Query{}); return err },
		"CountProducts": func() error { _, err := products.CountProducts(ctx, id, nil); return err },
		"InsertProduct": func() error {
			_, err := products.InsertProduct(ctx, &biz.Product{}, biz.SealedSecret{})
			return err
		},
		"UpdateProduct": func() error { _, err := products.UpdateProduct(ctx, &biz.Product{}); return err },
		"GetSecret":     func() error { _, err := products.GetSecret(ctx, id, id); return err },
		"UpdateSecret": func() error {
			_, err := products.UpdateSecret(ctx, id, id, biz.SealedSecret{})
			return err
		},
		"SoftDeleteProduct":  func() error { _, err := products.SoftDeleteProduct(ctx, id, id); return err },
		"GetCategory":        func() error { _, err := categories.GetCategory(ctx, id, biz.LockNone); return err },
		"ListCategories":     func() error { _, err := categories.ListCategories(ctx, listing.Query{}); return err },
		"CountCategories":    func() error { _, err := categories.CountCategories(ctx, nil); return err },
		"InsertCategory":     func() error { _, err := categories.InsertCategory(ctx, &biz.Category{}); return err },
		"UpdateCategory":     func() error { _, err := categories.UpdateCategory(ctx, &biz.Category{}); return err },
		"SoftDeleteCategory": func() error { return categories.SoftDeleteCategory(ctx, id) },
		"HasChildren":        func() error { _, err := categories.HasChildren(ctx, id); return err },
		"AllocateKey":        func() error { _, err := routes.AllocateKey(ctx, id, id); return err },
		"TombstoneRoute":     func() error { return routes.TombstoneRoute(ctx, id, id) },
		"AddProduct":         func() error { return usage.AddProduct(ctx, id, 1, biz.Quota{}) },
		"RemoveProduct":      func() error { return usage.RemoveProduct(ctx, id) },
		"AdjustTSLBytes":     func() error { return usage.AdjustTSLBytes(ctx, id, 1, 1) },
		"InitThingModel":     func() error { return init.InitThingModel(ctx, id, id, biz.ThingModelDoc{}) },
		"CopyFromProduct":    func() error { _, err := init.CopyFromProduct(ctx, id, id, id); return err },
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			require.ErrorIs(t, call(), errNotInTx)
		})
	}
}

func TestRandomBase62(t *testing.T) {
	t.Parallel()
	seen := map[string]bool{}
	counts := map[rune]int{}
	for range 2000 {
		k := NewProductKey()
		require.Len(t, k, ProductKeyLength)
		assert.False(t, seen[k], "随机键重复")
		seen[k] = true
		for _, r := range k {
			counts[r]++
		}
	}
	assert.Len(t, counts, 62, "字母表中的每个字符都会出现")
	for r, n := range counts {
		assert.True(t, strings.ContainsRune(crypto.Base62Alphabet, r))
		assert.InDelta(t, 2000*ProductKeyLength/62, n, 200, "分布近似均匀：%c", r)
	}
	assert.Len(t, crypto.RandomBase62(0), 0)
}

// fakeCipher 是可控的字段加密：密文为明文反转加前缀，记录 AAD。
type fakeCipher struct {
	aad []crypto.AAD
	err error
}

func (f *fakeCipher) Encrypt(_ context.Context, aad crypto.AAD, pt []byte) ([]byte, uint32, error) {
	f.aad = append(f.aad, aad)
	if f.err != nil {
		return nil, 0, f.err
	}
	return append([]byte("enc:"), pt...), 7, nil
}

func (f *fakeCipher) Decrypt(_ context.Context, aad crypto.AAD, ct []byte) ([]byte, error) {
	f.aad = append(f.aad, aad)
	if f.err != nil {
		return nil, f.err
	}
	return []byte(strings.TrimPrefix(string(ct), "enc:")), nil
}

func TestProductSecrets(t *testing.T) {
	t.Parallel()
	_, err := NewProductSecrets(nil)
	require.Error(t, err)
	fc := &fakeCipher{}
	s, err := NewProductSecrets(fc)
	require.NoError(t, err)
	secret := s.Generate()
	require.Len(t, secret, ProductSecretLength)
	tenant, product := uuid.New(), uuid.New()
	sealed, err := s.Seal(context.Background(), tenant, product, secret)
	require.NoError(t, err)
	assert.Equal(t, uint32(7), sealed.KeyVersion)
	got, err := s.Open(context.Background(), tenant, product, sealed)
	require.NoError(t, err)
	assert.Equal(t, secret, got)
	want := crypto.AAD{TenantID: tenant.String(), Table: "product", Column: "secret", RowID: product.String()}
	assert.Equal(t, []crypto.AAD{want, want}, fc.aad, "AAD 绑定租户、表、列与产品 ID")

	fc.err = errors.New("kms down")
	_, err = s.Seal(context.Background(), tenant, product, secret)
	require.ErrorIs(t, err, fc.err)
	assert.NotContains(t, err.Error(), secret, "错误信息不含密钥")
	_, err = s.Open(context.Background(), tenant, product, sealed)
	require.ErrorIs(t, err, fc.err)
}

func TestNoDeviceService(t *testing.T) {
	t.Parallel()
	n, err := NewDeviceCounter().CountProductDevices(context.Background(), uuid.New(), uuid.New())
	require.NoError(t, err)
	assert.Zero(t, n, "仓库中尚无 device 服务时平台中不存在设备（D13）")
}
