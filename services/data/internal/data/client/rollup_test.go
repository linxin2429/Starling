package client

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/schema"
)

type rollupProduct struct {
	deviceDirectories
	config *productv1.ProductConfig
}

func (p *rollupProduct) Config(_ context.Context, k productclient.Key) (*productv1.ProductConfig, error) {
	p.key = k
	return p.config, p.cfgErr
}

func TestRollupProduct(t *testing.T) {
	t.Parallel()
	tenant, product := idgen.New(), idgen.New()
	source := &rollupProduct{}
	c := DeviceCatalog{Configs: source, Schemas: source}
	ctx := t.Context()
	for _, cfg := range []*productv1.ProductConfig{nil, {ProductKey: "abc"}, {ThingModelVersion: 1}} {
		source.config = cfg
		_, _, err := c.Product(ctx, tenant, product)
		require.ErrorIs(t, err, biz.ErrPropertyNotFound)
	}
	source.config = &productv1.ProductConfig{ProductKey: "abc", ThingModelVersion: 4}
	key, dir, err := c.Product(ctx, tenant, product)
	require.NoError(t, err)
	require.Equal(t, "abc", key)
	require.Contains(t, dir, "temp")
	require.Equal(t, productclient.ByID(tenant, product), source.key)
	require.Equal(t, source.key, source.dirKey)
	require.EqualValues(t, 4, source.minimum)
	source.dirErr = context.DeadlineExceeded
	_, _, err = c.Product(ctx, tenant, product)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	source.cfgErr = context.DeadlineExceeded
	_, _, err = c.Product(ctx, tenant, product)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	source.cfgErr = schema.ErrProductNotFound
	_, _, err = c.Product(ctx, tenant, product)
	require.ErrorIs(t, err, biz.ErrPropertyNotFound)
}
