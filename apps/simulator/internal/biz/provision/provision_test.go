package provision

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/scenario"
	"github.com/linxin2429/Starling/pkg/idgen"
)

type gateway struct {
	tenant   string
	products int
	batches  [][]string
	failAt   int
}

func (g *gateway) CreateProduct(_ context.Context, d scenario.Demand, name string) (Product, error) {
	g.products++
	if !strings.HasPrefix(name, "tag-") {
		return Product{}, errors.New("bad name")
	}
	return Product{Key: d.Key, TenantID: g.tenant, ProductID: idgen.NewString(), ProductKey: "abcdefgh", Profile: d.Profile}, nil
}

func (g *gateway) CreateDevices(_ context.Context, p *Product, names []string) ([]Credential, error) {
	g.batches = append(g.batches, names)
	if len(g.batches) == g.failAt {
		return nil, errors.New("lost response")
	}
	out := make([]Credential, len(names))
	for i, n := range names {
		out[i] = Credential{ProductID: p.ProductID, DeviceID: idgen.NewString(), DeviceName: n, Auth: "secret", Secret: strings.Repeat("X", 32)}
	}
	return out, nil
}

type sink struct {
	writes  []int
	commits int
	failure int
}

func (w *sink) Commit(_ Metadata) error {
	w.commits++
	if w.commits == w.failure {
		return errors.New("metadata")
	}
	return nil
}

func (w *sink) Append(batch []Credential) error {
	w.writes = append(w.writes, len(batch))
	if w.failure < 0 {
		return errors.New("disk")
	}
	return nil
}

func spec() *scenario.Scenario {
	return &scenario.Scenario{Tenants: []string{"a"}, Groups: []scenario.Group{
		{Count: 503, Profile: "json4", Product: "std", Auth: "secret"},
	}}
}

func TestResume(t *testing.T) {
	sc := spec()
	g := gateway{tenant: idgen.NewString(), failAt: 2}
	tenants := map[string]string{"a": g.tenant}
	w := sink{}
	c := Catalog{}
	for _, tag := range []string{"", "A", strings.Repeat("a", 33)} {
		require.Error(t, c.Prepare(t.Context(), tag, sc, tenants, &g, &w))
	}
	do := func() error { return c.Prepare(t.Context(), "tag", sc, tenants, &g, &w) }
	require.ErrorContains(t, do(), "lost response")
	require.Equal(t, []int{500}, w.writes)
	require.Error(t, c.Check(sc, tenants))
	require.NoError(t, do())
	require.Len(t, g.batches, 3)
	require.NotEqual(t, g.batches[1], g.batches[2])
	require.Equal(t, []int{500, 3}, w.writes)
	require.NoError(t, do())
	require.Equal(t, 1, g.products)
	require.True(t, c.Meta.Complete)
	require.Error(t, c.Prepare(t.Context(), "two", sc, tenants, &g, &w))
	sc.Groups[0].Count++
	require.Error(t, do())
	c.Meta.Complete = false
	tenants["a"] = idgen.NewString()
	require.Error(t, do())
	delete(tenants, "a")
	require.Error(t, do())
}

func TestP3DistinctTenants(t *testing.T) {
	sc := spec()
	sc.Tenants = []string{"a", "b"}
	sc.Groups[0].Profile = "json2"
	sc.Groups[0].Count = 2
	tenants := map[string]string{"a": idgen.NewString(), "b": idgen.NewString()}
	c := Catalog{Meta: Metadata{Complete: true}, Devices: map[string][]Credential{}}
	for _, d := range sc.Demands() {
		id := idgen.NewString()
		c.Meta.Products = append(c.Meta.Products, Product{
			Key: d.Key, ProductID: id, TenantID: tenants[d.Tenant],
			Profile: d.Profile, LateThresholdMS: scenario.SampleThreshold.Milliseconds(),
		})
		c.Devices[id] = []Credential{{DeviceID: idgen.NewString()}}
	}
	require.NoError(t, c.Check(sc, tenants))
	tenants["b"] = tenants["a"]
	c.Meta.Products[1].TenantID = tenants["a"]
	require.Error(t, c.Check(sc, tenants))
	tenants["b"] = idgen.NewString()
	c.Meta.Products[1].TenantID = tenants["b"]
	c.Meta.Products[0].LateThresholdMS = 0
	require.Error(t, c.Check(sc, tenants))
}

func TestPersistFailures(t *testing.T) {
	g := gateway{tenant: idgen.NewString()}
	tenants := map[string]string{"a": g.tenant}
	for _, i := range []int{-1, 1, 2, 3} {
		c := Catalog{}
		require.Error(t, c.Prepare(t.Context(), "tag", spec(), tenants, &g, &sink{failure: i}))
		require.False(t, c.Meta.Complete)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	c := Catalog{}
	require.ErrorIs(t, c.Prepare(ctx, "tag", spec(), tenants, &g, &sink{}), context.Canceled)
	require.ErrorIs(t, c.fill(ctx, &Product{}, 1, &g, &sink{}), context.Canceled)
	require.Error(t, c.Prepare(t.Context(), "tag", spec(), map[string]string{"a": "other"}, &g, &sink{}))
	require.Error(t, c.Prepare(t.Context(), "bad", spec(), tenants, &g, &sink{}))
}

func TestCredential(t *testing.T) {
	p := &Product{ProductID: idgen.NewString(), Key: scenario.Key{Auth: "secret"}}
	g := gateway{}
	names := []string{"tag-1", "tag-2"}
	d, err := g.CreateDevices(t.Context(), p, names)
	require.NoError(t, err)
	require.NoError(t, validateBatch(p, names, d))
	require.Error(t, validateBatch(p, names, d[:1]))
	d[1].DeviceID = d[0].DeviceID
	require.Error(t, validateBatch(p, names, d))
	c := d[0]
	require.NotContains(t, fmt.Sprintf("%s %#v", c, c), c.Secret)
	c.Secret = ""
	require.False(t, c.Valid())
	c.Auth = "bad"
	require.False(t, c.Valid())
	c.Auth, c.KeyPath, c.CertPath = "x509", "key", "cert"
	require.True(t, c.Valid())
	c.DeviceID = "invalid"
	require.False(t, c.Valid())
}
