//go:build integration

package data_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/product/internal/biz"
)

// templateDoc 返回一份规范文档（模拟品类标准模板）。
func templateDoc(t *testing.T) biz.ThingModelDoc {
	t.Helper()
	m, err := tsl.Parse([]byte(`{"schema":"starling.tsl/v1","properties":[` +
		`{"identifier":"temperature","name":"温度","accessMode":"r","dataType":{"type":"double","specs":{"unit":"℃"}}},` +
		`{"identifier":"label","name":"含 \"引号\" 与 \\ 的标签","accessMode":"rw","dataType":{"type":"text","specs":{"maxLength":64}}}]}`))
	require.NoError(t, err)
	doc, err := biz.CanonicalTemplate(m)
	require.NoError(t, err)
	return doc
}

// draftOf 以表 owner 读取产品草稿的字节、摘要与基线版本。
func draftOf(t *testing.T, e *repoEnv, productID uuid.UUID) (content, sha string, base int64) {
	t.Helper()
	require.NoError(t, e.adminRow(t,
		"SELECT content, content_sha256, base_version FROM product_tsl_draft WHERE product_id = $1", productID).
		Scan(&content, &sha, &base))
	return content, sha, base
}

func TestProductInitThingModel(t *testing.T) {
	e := newRepoEnv(t)
	ctx := t.Context()
	tenant := idgen.New()
	doc := templateDoc(t)
	src := e.create(t, newProduct(tenant, "源"), doc)

	// 草稿字节与写入的规范文档相同，摘要一致；台账为从未发布的空台账
	content, sha, base := draftOf(t, e, src.ID)
	assert.Equal(t, string(doc.Content), content)
	assert.Equal(t, doc.SHA256, sha)
	assert.Equal(t, tsl.Digest([]byte(content)), sha)
	assert.Zero(t, base)
	var raw string
	var version, rowBytes, columns int64
	require.NoError(t, e.adminRow(t,
		"SELECT ledger::text, version, row_bytes, column_count FROM product_tsl_ledger WHERE product_id = $1", src.ID).
		Scan(&raw, &version, &rowBytes, &columns))
	ledger, err := tsl.UnmarshalLedger([]byte(raw))
	require.NoError(t, err)
	assert.Zero(t, ledger.Version())
	assert.Empty(t, ledger.Columns())
	assert.Equal(t, [3]int64{0, tsl.TimestampBytes, 1 + tsl.TagColumns}, [3]int64{version, rowBytes, columns})

	// 源产品的 Topic 类与一个已发布版本；复制只复制草稿与 Topic 类
	for _, path := range []string{"telemetry/up", "cmd/+"} {
		execAs(t, e, tenant, `INSERT INTO product_topic_class (id, tenant_id, product_id, path, access, description,
created_by, updated_by) VALUES (?, ?, ?, ?, 'sub', '说明', 's', 's')`, idgen.New(), tenant, src.ID, path)
	}
	execAs(t, e, tenant, `INSERT INTO product_tsl_version (id, tenant_id, product_id, version, content, content_sha256,
row_bytes, column_count, charged_bytes, created_by, updated_by) VALUES (?, ?, ?, 1, ?, ?, 8, 4, 1, 's', 's')`,
		idgen.New(), tenant, src.ID, string(doc.Content), doc.SHA256)

	dst := newProduct(tenant, "副本")
	var draftBytes int64
	require.NoError(t, e.tx.InTx(ctx, tenant, func(ctx context.Context) error {
		key, err := e.routes.AllocateKey(ctx, tenant, dst.ID)
		if err != nil {
			return err
		}
		dst.ProductKey = key
		if _, err := e.products.InsertProduct(ctx, dst, biz.SealedSecret{Cipher: []byte("c"), KeyVersion: 1}); err != nil {
			return err
		}
		draftBytes, err = e.init.CopyFromProduct(ctx, tenant, src.ID, dst.ID)
		return err
	}))
	assert.Equal(t, int64(len(doc.Content)), draftBytes)
	content, sha, base = draftOf(t, e, dst.ID)
	assert.Equal(t, string(doc.Content), content, "复制的草稿字节与源相同")
	assert.Equal(t, doc.SHA256, sha)
	assert.Zero(t, base)
	assert.Equal(t, 1, e.countRows(t, "product_tsl_ledger WHERE product_id = $1 AND version = 0", dst.ID))
	assert.Equal(t, 0, e.countRows(t, "product_tsl_version WHERE product_id = $1", dst.ID), "不复制已发布版本")
	assert.Equal(t, 2, e.countRows(t,
		"product_topic_class WHERE product_id = $1 AND tenant_id = $2 AND access = 'sub' AND description = '说明' "+
			"AND revision = 1 AND path IN ('telemetry/up', 'cmd/+')", dst.ID, tenant), "复制 Topic 类")
	assert.Equal(t, 2, e.countRows(t, "product_topic_class WHERE product_id = $1", src.ID), "源产品不变")

	// 源产品没有草稿（数据不一致）时返回 INTERNAL；没有 Topic 类时只复制草稿
	err = e.tx.InTx(ctx, tenant, func(ctx context.Context) error {
		_, err := e.init.CopyFromProduct(ctx, tenant, idgen.New(), idgen.New())
		return err
	})
	assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err))
	plain := e.create(t, newProduct(tenant, "无 Topic 类"), emptyDoc(t))
	require.NoError(t, e.tx.InTx(ctx, tenant, func(ctx context.Context) error {
		n, err := e.init.CopyFromProduct(ctx, tenant, plain.ID, idgen.New())
		assert.Equal(t, int64(len(emptyDoc(t).Content)), n)
		return err
	}))

	// 他租户不能复制（RLS：源草稿不可见）
	other := idgen.New()
	err = e.tx.InTx(ctx, other, func(ctx context.Context) error {
		_, err := e.init.CopyFromProduct(ctx, other, src.ID, idgen.New())
		return err
	})
	assert.Equal(t, errorx.CodeInternal, errorx.CodeOf(err))
}
