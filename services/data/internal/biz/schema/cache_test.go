package schema

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/data/internal/biz"
	"github.com/linxin2429/Starling/services/data/internal/biz/circuit"
)

type models struct {
	storage  *Storage
	versions map[int64]*tsl.Model
	err      error
	calls    int
	fetched  []int64
	block    chan struct{}
}

func (m *models) Resolve(ctx context.Context, _ Key) (*Storage, error) {
	m.calls++
	if m.block != nil {
		select {
		case <-m.block:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return m.storage, m.err
}

func (m *models) Model(_ context.Context, _ Key, v int64) (*tsl.Model, error) {
	m.fetched = append(m.fetched, v)
	if m.err != nil {
		return nil, m.err
	}
	return m.versions[v], nil
}

func productKey() Key { return Key{TenantID: uuid.New(), ProductID: uuid.New()} }
func modelSource() *models {
	makeModel := func(field string) *tsl.Model {
		return &tsl.Model{
			Properties: []tsl.Property{{Identifier: "Temp", DataType: tsl.DataType{Type: tsl.TypeFloat}}},
			Modules: []tsl.Module{{Identifier: "Sys", Properties: []tsl.Property{
				{Identifier: "Sample", DataType: tsl.DataType{Type: tsl.TypeStruct, Struct: &tsl.StructSpecs{
					Fields: []tsl.Field{{Identifier: field, DataType: tsl.DataType{Type: tsl.TypeText}}},
				}}},
			}}},
		}
	}
	return &models{
		storage: &Storage{
			Version: 3, Columns: []tsl.Column{
				{Name: "c_temp", Type: tsl.ColumnFloat, FirstVersion: 1},
				{Name: "c_sys__sample__first", Type: tsl.ColumnVarchar, Length: 32, FirstVersion: 1, Deprecated: true},
				{Name: "c_sys__sample__last", Type: tsl.ColumnVarchar, Length: 64, FirstVersion: 3},
			},
			ExtProperties: []tsl.ExtProperty{{Identifier: "Items", Encoding: tsl.ExtJSON}},
		},
		versions: map[int64]*tsl.Model{1: makeModel("First"), 3: makeModel("Last")},
	}
}

func TestCachedDirectory(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	m := modelSource()
	clk := clock.NewFake(time.Unix(22, 0))
	var triggers []string
	c := NewCache(m, Options{Clock: clk, Refreshed: func(s string) { triggers = append(triggers, s) }})
	key := productKey()
	for range 2 {
		d, err := c.Directory(ctx, key.TenantID, key.ProductID, 3)
		require.NoError(t, err)
		require.Len(t, d, 3)
		assert.Equal(t, tsl.ExtJSON, d["Items"].Ext)
		assert.Equal(t, []Field{
			{Name: "c_sys__sample__first", Field: "First", Type: tsl.TypeText, Length: 32},
			{Name: "c_sys__sample__last", Field: "Last", Type: tsl.TypeText, Length: 64},
		}, d["Sys:Sample"].Columns)
	}
	assert.Equal(t, []int64{3, 1}, m.fetched)
	_, err := c.ForWrite(ctx, key, 2, []string{"Temp"})
	require.NoError(t, err)
	_, err = c.ForWrite(ctx, key, 2, []string{"temp"})
	require.ErrorIs(t, err, ErrUnknownProperty)
	_, err = c.ForWrite(ctx, key, 0, []string{"bad"})
	require.ErrorIs(t, err, ErrUnknownProperty)
	_, err = c.ForWrite(ctx, key, 0, []string{"bad"})
	require.ErrorIs(t, err, ErrThrottled)
	clk.Advance(10 * time.Second)
	m.storage = &Storage{Version: 4, ExtProperties: []tsl.ExtProperty{{Identifier: "bad", Encoding: tsl.ExtText}}}
	_, err = c.ForWrite(ctx, key, 0, []string{"bad"})
	require.NoError(t, err)
	m.storage = &Storage{Version: 1}
	s, err := c.Refresh(ctx, key)
	require.NoError(t, err)
	require.EqualValues(t, 4, s.Version)
	_, err = c.ForWrite(ctx, key, 5, []string{"bad"})
	require.ErrorIs(t, err, ErrStale)
	assert.Equal(t, []string{"miss", "unknown", "unknown", "compensation", "version"}, triggers)
}

func TestMergeConcurrentMisses(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		m := modelSource()
		m.block = make(chan struct{})
		c := NewCache(m, Options{Clock: clock.Real()})
		key := productKey()
		var wg sync.WaitGroup
		for range 32 {
			wg.Go(func() {
				s, err := c.Storage(t.Context(), key, 2, true)
				assert.NoError(t, err)
				assert.Same(t, m.storage, s)
			})
		}
		synctest.Wait()
		close(m.block)
		wg.Wait()
		assert.Equal(t, 1, m.calls)
	})
}

func TestProductCircuit(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	m := modelSource()
	m.err = biz.ErrUnavailable
	clk := clock.NewFake(time.Unix(22, 0))
	b := circuit.New(circuit.Options{Clock: clk, Failures: 5, Successes: 3, Interval: time.Second})
	c := NewCache(m, Options{Clock: clk, Breaker: b})
	key := productKey()
	for range 7 {
		_, err := c.Directory(ctx, key.TenantID, key.ProductID, 1)
		require.ErrorIs(t, err, biz.ErrUnavailable)
	}
	assert.False(t, b.IsOpen())
	for range 5 {
		_, err := c.ForWrite(ctx, key, 1, nil)
		require.ErrorIs(t, err, biz.ErrUnavailable)
	}
	assert.True(t, b.IsOpen())
	_, err := c.Refresh(ctx, key)
	require.ErrorIs(t, err, biz.ErrUnavailable)
	assert.Equal(t, 12, m.calls)
	target := circuit.Target{TenantID: key.TenantID, ID: key.ProductID}
	require.ErrorIs(t, c.Probe(ctx, target), biz.ErrUnavailable)
	m.err = ErrProductNotFound
	require.NoError(t, c.Probe(ctx, target))
	m.err = nil
	require.NoError(t, c.Probe(ctx, target))
	s, err := c.Storage(ctx, key, 3, true)
	require.NoError(t, err)
	assert.Equal(t, int64(3), s.Version)
}

func TestCorruptSchemaRejected(t *testing.T) {
	t.Parallel()
	for _, change := range []func(m *models){
		func(m *models) { m.storage.Version = 0 },
		func(m *models) { m.storage.Columns[1].Name = "c_unmapped" },
		func(m *models) { m.storage.Columns[1].FirstVersion = 20 },
		func(m *models) { m.storage.ExtProperties[0].Encoding = 0 },
		func(m *models) { delete(m.versions, 1) },
	} {
		source := modelSource()
		change(source)
		c := NewCache(source, Options{Clock: clock.Real()})
		_, err := c.ForWrite(t.Context(), productKey(), 0, []string{"Other"})
		require.ErrorIs(t, err, ErrInvalidSchema)
	}
	source := modelSource()
	c := NewCache(source, Options{Clock: clock.Real()})
	key := productKey()
	_, err := c.Refresh(t.Context(), key)
	require.NoError(t, err)
	source.err = errors.New("model unavailable")
	_, err = c.ForWrite(t.Context(), key, 1, []string{"Temp"})
	require.ErrorIs(t, err, source.err)
}
