package data

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	eventv1 "github.com/linxin2429/Starling/api/gen/go/iot/event/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/pkg/ruleengine"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/rule/internal/biz/catalog"
)

type accessModelRPC struct {
	t               *testing.T
	tenant, product uuid.UUID
	cfg             *productv1.ProductConfig
	doc             *productv1.ResolveThingModelResponse
	cfgErr, docErr  error
	versions        []int64
	configs         int
}

func (f *accessModelRPC) ResolveProductConfig(ctx context.Context, k productclient.Key) (*productv1.ProductConfig, error) {
	checkAccessService(ctx, f.t)
	assert.Equal(f.t, productclient.ByID(f.tenant, f.product), k)
	f.configs++
	return f.cfg, f.cfgErr
}

func (f *accessModelRPC) ResolveThingModel(ctx context.Context, tenant, product uuid.UUID, version int64) (
	*productv1.ResolveThingModelResponse, error,
) {
	checkAccessService(ctx, f.t)
	assert.Equal(f.t, f.tenant, tenant)
	assert.Equal(f.t, f.product, product)
	assert.Positive(f.t, version)
	f.versions = append(f.versions, version)
	return f.doc, f.docErr
}

func newModelAccess(t *testing.T) (*Access, *accessModelRPC) {
	t.Helper()
	f := &accessModelRPC{t: t, tenant: idgen.New(), product: idgen.New()}
	f.cfg = &productv1.ProductConfig{
		TenantId: f.tenant.String(), ProductId: f.product.String(), ProductKey: "testProduct1",
		State: productv1.Product_STATE_PUBLISHED, DataFormat: productv1.DataFormat_DATA_FORMAT_ALINK_JSON,
		Revision: 9, ThingModelVersion: 5, ScriptVersion: 3,
		TopicClasses: []*productv1.TopicClass{
			{Path: "up", Access: productv1.TopicClass_ACCESS_PUB},
			{Path: "down/+", Access: productv1.TopicClass_ACCESS_SUB},
			{Path: "chat", Access: productv1.TopicClass_ACCESS_ALL, ScriptEnabled: true},
		},
	}
	source := accessTSL()
	raw, err := source.Marshal()
	require.NoError(t, err)
	f.doc = &productv1.ResolveThingModelResponse{Version: 5, Content: string(raw), ContentSha256: tsl.Digest(raw)}
	return &Access{Products: f}, f
}

func accessTSL() *tsl.Model {
	integer := tsl.DataType{Type: tsl.TypeLong, Int: &tsl.IntSpecs{Unit: "ms"}}
	temp := tsl.DataType{Type: tsl.TypeDouble, Float: &tsl.FloatSpecs{Unit: "C"}}
	mode := tsl.DataType{Type: tsl.TypeEnum, Enum: &tsl.EnumSpecs{Items: []tsl.EnumItem{{Value: 7, Label: "high"}, {Value: 2, Label: "low"}}}}
	flag := tsl.DataType{Type: tsl.TypeBool}
	field := func(key string, dt tsl.DataType) tsl.Field {
		return tsl.Field{Identifier: key, Name: key, DataType: dt}
	}
	prop := func(key string, dt tsl.DataType) tsl.Property {
		return tsl.Property{Identifier: key, Name: key, DataType: dt, AccessMode: tsl.ReadOnly}
	}
	reading := tsl.DataType{Type: tsl.TypeStruct, Struct: &tsl.StructSpecs{Fields: []tsl.Field{field("temp", temp)}}}
	series := tsl.DataType{Type: tsl.TypeArray, Array: &tsl.ArraySpecs{MaxSize: 2, Item: reading}}
	return &tsl.Model{
		Properties: []tsl.Property{
			prop("age", integer), prop("enabled", flag), prop("probes", series),
			prop("label", tsl.DataType{Type: tsl.TypeText, Text: &tsl.TextSpecs{MaxLength: 10}}),
			{Identifier: "mode", Name: "mode", AccessMode: tsl.ReadWrite, DataType: mode},
		},
		Events: []tsl.Event{{Identifier: "fault", Name: "fault", Level: tsl.LevelError, Outputs: []tsl.Field{
			field("at", tsl.DataType{Type: tsl.TypeDate}), field("mode", mode),
		}}},
		Modules: []tsl.Module{{
			Identifier: "zone", Name: "zone",
			Properties: []tsl.Property{prop("temp", temp)},
			Services:   []tsl.Service{{Identifier: "cool", Name: "cool", CallType: tsl.CallSync, Inputs: []tsl.Field{field("target", temp)}}},
		}},
	}
}

func TestAccessModel(t *testing.T) {
	t.Parallel()
	a, f := newModelAccess(t)
	ctx := scopeTokenContext(t)
	m, err := a.Model(ctx, f.tenant.String(), f.product.String(), 0)
	require.NoError(t, err)
	assert.Equal(t, []int64{5}, f.versions)
	assert.EqualValues(t, 9, m.Revision)
	assert.EqualValues(t, 5, m.Version)
	assert.EqualValues(t, 3, m.ScriptVersion)
	assert.Equal(t, f.doc.GetContentSha256(), m.Digest)
	assert.Equal(t, ruleengine.Field{Type: ruleengine.Int, Unit: "ms"}, m.Fields["age"])
	assert.Equal(t, ruleengine.Field{Type: ruleengine.Enum, Members: []int64{2, 7}}, m.Fields["mode"])
	assert.Equal(t, ruleengine.Field{Type: ruleengine.Bool}, m.Fields["enabled"])
	assert.Equal(t, ruleengine.Field{Type: ruleengine.Text}, m.Fields["label"])
	assert.True(t, m.Writable["mode"])
	assert.False(t, m.Writable["age"])
	assert.Equal(t, []string{"fault"}, m.Events)
	assert.Equal(t, "error", m.EventLevels["fault"])
	assert.Equal(t, ruleengine.Date, m.EventFields["fault"]["at"].Type)
	expected := ruleengine.Field{Type: ruleengine.Double, Unit: "C"}
	assert.Equal(t, expected, m.Fields["zone:temp"])
	assert.Equal(t, expected, m.Fields["probes[1].temp"])
	assert.NotContains(t, m.Fields, "probes[2].temp")
	assert.Equal(t, expected, m.Services["zone:cool"]["target"])
	assert.True(t, m.Synchronous["zone:cool"])
	assert.Equal(t, map[string]bool{"down/+": false, "chat": true}, m.Topics)
	assert.Equal(t, map[string]bool{"up": false, "chat": true}, m.PublishTopics)
	for _, key := range []string{"property/zone:temp", "property/probes[1].temp", "event/fault/at", "service/zone:cool/target"} {
		assert.Len(t, m.Signatures[key], 64)
	}
	assert.Equal(t, m.Signatures["property/probes[1].temp"], m.Signatures["property/probes[0].temp"])
}

func TestAccessPinnedModel(t *testing.T) {
	t.Parallel()
	a, f := newModelAccess(t)
	ctx := scopeTokenContext(t)
	f.doc.Version = 4
	cache, err := productclient.NewCache(f, productclient.DefaultOptions())
	require.NoError(t, err)
	a.Cache = cache
	for range 2 {
		m, err := a.Model(ctx, f.tenant.String(), f.product.String(), 4)
		require.NoError(t, err)
		assert.EqualValues(t, 4, m.Version)
	}
	require.Equal(t, []int64{4}, f.versions)
	// 配置每次强读，旧版本权威证明失效时不能沿用已缓存的模型。
	f.cfg.ThingModelVersion = 3
	_, err = a.Model(ctx, f.tenant.String(), f.product.String(), 4)
	require.ErrorIs(t, err, catalog.ErrIncomplete)
	f.cfg.ThingModelVersion = 0
	model, err := a.Model(ctx, f.tenant.String(), f.product.String(), 0)
	require.NoError(t, err)
	assert.Empty(t, model.Fields)
	assert.Zero(t, model.Version)
	assert.Equal(t, []int64{4}, f.versions)
}

func TestAccessModelRejects(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		edit func(*accessModelRPC)
	}{
		{"tenant", func(f *accessModelRPC) { f.cfg.TenantId = idgen.NewString() }},
		{"product", func(f *accessModelRPC) { f.cfg.ProductId = idgen.NewString() }},
		{"unpublished", func(f *accessModelRPC) { f.cfg.State = 0 }},
		{"revision", func(f *accessModelRPC) { f.cfg.Revision = 0 }},
		{"raw", func(f *accessModelRPC) {
			f.cfg.DataFormat = productv1.DataFormat_DATA_FORMAT_RAW
			f.cfg.ScriptVersion = 0
		}},
		{"topic", func(f *accessModelRPC) { f.cfg.TopicClasses[0].Path = "bad/+" }},
		{"version", func(f *accessModelRPC) { f.doc.Version++ }},
		{"digest", func(f *accessModelRPC) { f.doc.ContentSha256 = "altered" }},
		{"malformed", func(f *accessModelRPC) { f.doc.Content = "{}"; f.doc.ContentSha256 = tsl.Digest([]byte("{}")) }},
		{"config_error", func(f *accessModelRPC) { f.cfgErr = errors.New("配置服务不可用") }},
		{"model_error", func(f *accessModelRPC) { f.docErr = errors.New("模型服务不可用") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			a, f := newModelAccess(t)
			tc.edit(f)
			_, err := a.Model(scopeTokenContext(t), f.tenant.String(), f.product.String(), 0)
			require.Error(t, err)
		})
	}
	a, f := newModelAccess(t)
	_, err := a.Model(t.Context(), "unknown", f.product.String(), 0)
	require.ErrorIs(t, err, catalog.ErrIncomplete)
}

func TestModelProjectionLimit(t *testing.T) {
	t.Parallel()
	source := accessTSL()
	p := modelProjection{left: 1, model: &catalog.Model{Signatures: map[string]string{}}, scalars: map[*tsl.DataType]projectedScalar{}}
	err := p.add(map[string]ruleengine.Field{}, "property/", "probes", &source.Properties[2].DataType)
	require.ErrorIs(t, err, catalog.ErrBudget)
	_, err = p.params("event/test/", source.Events[0].Outputs)
	require.ErrorIs(t, err, catalog.ErrBudget)
}

func TestModelProjectionConstraints(t *testing.T) {
	t.Parallel()
	a := tsl.DataType{Type: tsl.TypeInt, Int: &tsl.IntSpecs{Unit: "ms", Min: new(int64(0))}}
	before, err := projectScalar(&a)
	require.NoError(t, err)
	a.Int.Max = new(int64(50))
	after, err := projectScalar(&a)
	require.NoError(t, err)
	assert.Equal(t, before.field, after.field)
	assert.NotEqual(t, before.signature, after.signature)
	a.Type = tsl.TypeLong
	wider, err := projectScalar(&a)
	require.NoError(t, err)
	assert.NotEqual(t, after.signature, wider.signature)
	item := accessTSL().Properties[4].DataType
	first, err := projectScalar(&item)
	require.NoError(t, err)
	item.Enum.Items[0].Label = "display"
	item.Enum.Items[0], item.Enum.Items[1] = item.Enum.Items[1], item.Enum.Items[0]
	second, err := projectScalar(&item)
	require.NoError(t, err)
	assert.Equal(t, first, second)
}

func accessChanged(t *testing.T, f *accessModelRPC) *mq.Message {
	t.Helper()
	payload, err := anypb.New(&productv1.ProductChangedPayload{
		ProductKey: f.cfg.GetProductKey(), Revision: f.cfg.GetRevision(),
		Change: productv1.ProductChangedPayload_CHANGE_TOPIC_CLASSES_CHANGED,
	})
	require.NoError(t, err)
	raw, err := proto.Marshal(&eventv1.DomainEvent{
		Id: idgen.NewString(), TenantId: f.tenant.String(), Source: "/iot/product", AggregateType: "product",
		AggregateId: f.product.String(), AggregateVersion: f.cfg.GetRevision(), Payload: payload,
	})
	require.NoError(t, err)
	h := nats.Header{}
	h.Set(mq.HeaderType, productclient.TypeProductChanged)
	h.Set(mq.HeaderTenant, f.tenant.String())
	return &mq.Message{Subject: productclient.SubjectProductChanged, Header: h, Data: raw}
}

func TestAccessCachedModel(t *testing.T) {
	t.Parallel()
	a, f := newModelAccess(t)
	ctx := scopeTokenContext(t)
	tenant := f.tenant.String()
	opts := productclient.DefaultOptions()
	opts.RefreshChanges = true
	var err error
	a.Cache, err = productclient.NewCache(f, opts)
	require.NoError(t, err)
	pinned, err := a.Model(ctx, tenant, f.product.String(), 0)
	require.NoError(t, err)
	for range 2 {
		_, same, cacheErr := a.CachedModel(ctx, tenant, pinned)
		require.NoError(t, cacheErr)
		assert.True(t, same)
	}
	assert.Equal(t, 2, f.configs)
	assert.Equal(t, []int64{5}, f.versions)
	// 保留原配置和物模型，广播改变主题许可。必须刷新主题，不能改写已发布版本。
	f.cfg = proto.CloneOf(f.cfg)
	f.cfg.Revision++
	f.cfg.TopicClasses = f.cfg.TopicClasses[:1]
	handler := productclient.NewChangedHandler(a.Cache)
	require.NoError(t, handler.Handle(ctx, accessChanged(t, f)))
	next, same, err := a.CachedModel(ctx, tenant, pinned)
	require.NoError(t, err)
	assert.False(t, same)
	assert.Equal(t, 3, f.configs)
	assert.Empty(t, next.Topics)
	assert.NotEmpty(t, pinned.Topics)
	assert.Equal(t, pinned.Signatures, next.Signatures)
	assert.Equal(t, []int64{5}, f.versions)
	f.cfg = proto.CloneOf(f.cfg)
	f.cfg.Revision++
	f.cfgErr = errors.New("产品服务不可用")
	require.NoError(t, handler.Handle(ctx, accessChanged(t, f)))
	_, _, err = a.CachedModel(ctx, tenant, pinned)
	require.Error(t, err)
	_, _, err = a.CachedModel(ctx, "wrong", pinned)
	require.ErrorIs(t, err, catalog.ErrIncomplete)
}

func TestAccessCachedModelFallback(t *testing.T) {
	t.Parallel()
	a, f := newModelAccess(t)
	pinned := catalog.Model{ProductID: f.product.String(), Version: 5}
	got, same, err := a.CachedModel(scopeTokenContext(t), f.tenant.String(), pinned)
	require.NoError(t, err)
	assert.False(t, same)
	assert.Equal(t, pinned.Version, got.Version)
}

func TestAccessReadingModel(t *testing.T) {
	t.Parallel()
	a, f := newModelAccess(t)
	ctx := scopeTokenContext(t)
	tenant, product := f.tenant.String(), f.product.String()
	_, err := a.ReadingModel(ctx, tenant, product, 0)
	require.ErrorIs(t, err, catalog.ErrIncomplete)
	got, err := a.ReadingModel(ctx, tenant, product, 5)
	require.NoError(t, err)
	assert.EqualValues(t, 5, got.Version)
	a.Cache, err = productclient.NewCache(f, productclient.DefaultOptions())
	require.NoError(t, err)
	_, err = a.ReadingModel(ctx, tenant, product, 5)
	require.NoError(t, err)
	// 上报先于广播到达，需要刷新配置，但绝不能沿用旧模型。
	f.cfg = proto.CloneOf(f.cfg)
	f.cfg.Revision++
	f.cfg.ThingModelVersion++
	f.doc = proto.CloneOf(f.doc)
	f.doc.Version++
	next, err := a.ReadingModel(ctx, tenant, product, 6)
	require.NoError(t, err)
	assert.EqualValues(t, 6, next.Version)
	assert.Equal(t, 3, f.configs)
	assert.Equal(t, []int64{5, 5, 6}, f.versions)
	_, err = a.ReadingModel(ctx, tenant, product, 7)
	require.ErrorIs(t, err, catalog.ErrIncomplete)
	assert.Equal(t, 3, f.configs)
}
