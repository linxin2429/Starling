package client

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

type modelSource struct {
	req     schema.Key
	version int64
	model   *tsl.Model
	err     error
}

func (s *modelSource) Get(_ context.Context, tid, pid uuid.UUID, version int64) (*tsl.Model, error) {
	s.req = schema.Key{TenantID: tid, ProductID: pid}
	s.version = version
	return s.model, s.err
}

func (s *modelSource) ResolveStorageSchema(_ context.Context, tid, pid uuid.UUID) (*productv1.StorageSchema, error) {
	s.req = schema.Key{TenantID: tid, ProductID: pid}
	return &productv1.StorageSchema{Version: 42, Columns: []*productv1.StorageColumn{{
		ColumnName: "c_status", Type: productv1.StorageColumn_COLUMN_TYPE_VARCHAR, LengthBytes: 100, FirstVersion: 5, Deprecated: true,
	}}, ExtProperties: []*productv1.ExtProperty{{Identifier: "custom", Encoding: productv1.ExtProperty_ENCODING_JSON}}}, s.err
}

func TestProducts(t *testing.T) {
	t.Parallel()
	const doc = `{"schema":"starling.tsl/v1","properties":[{"identifier":"rpm","name":"rpm","accessMode":"r","dataType":{"type":"int"}}]}`
	model, cost, err := CompileModel(doc)
	require.NoError(t, err)
	assert.Equal(t, 4*int64(len(doc)), cost)
	_, _, err = CompileModel("bad")
	require.ErrorIs(t, err, schema.ErrInvalidSchema)
	key := schema.Key{TenantID: idgen.New(), ProductID: idgen.New()}
	source := &modelSource{model: model}
	p := Products{Schemas: source, Models: source}
	versioned, err := p.Model(t.Context(), key, 11)
	require.NoError(t, err)
	assert.Equal(t, key, source.req)
	assert.Equal(t, int64(11), source.version)
	assert.Same(t, model, versioned)
	storage, err := p.Resolve(t.Context(), key)
	require.NoError(t, err)
	assert.Equal(t, key, source.req)
	assert.Equal(t, int64(42), storage.Version)
	assert.Equal(t, []tsl.ExtProperty{{Identifier: "custom", Encoding: tsl.ExtJSON}}, storage.ExtProperties)
	require.Len(t, storage.Columns, 1)
	col := storage.Columns[0]
	assert.Equal(t, "c_status", col.Name)
	assert.Equal(t, 100, col.Length)
	assert.Equal(t, int64(5), col.FirstVersion)
	assert.True(t, col.Deprecated)
	for _, tc := range []struct{ src, dst error }{
		{errorx.NotFound("PRODUCT_NOT_FOUND", "产品不存在"), schema.ErrProductNotFound},
		{errorx.NotFound("PRODUCT_TSL_NOT_PUBLISHED", "产品未发布"), schema.ErrProductNotFound},
		{productclient.ErrDataCorrupted, schema.ErrInvalidSchema},
		{context.DeadlineExceeded, context.DeadlineExceeded},
	} {
		source.err = tc.src
		_, err = p.Model(t.Context(), key, 12)
		require.ErrorIs(t, err, tc.dst)
		require.ErrorIs(t, err, tc.src)
		_, err = p.Resolve(t.Context(), key)
		require.ErrorIs(t, err, tc.dst)
	}
}
