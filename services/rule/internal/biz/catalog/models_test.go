package catalog

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/ruleengine"
)

type modelAccess struct {
	Access
	tenant  string
	current map[string]Model
	failure error
}

func (a *modelAccess) Model(_ context.Context, tenant, id string, version int64) (Model, error) {
	if a.tenant != tenant || version != 0 {
		return Model{}, ErrDenied
	}
	return a.current[id], a.failure
}

func sourceFixture() Model {
	return Model{
		ProductID: "meter", Format: "ALINK_JSON", PublishTopics: map[string]bool{"read": true}, Source: true, Revision: 5, Version: 3, Digest: "abc", ScriptVersion: 2,
		Fields: map[string]ruleengine.Field{
			"heat": {Type: ruleengine.Double, Unit: "C"},
			"mode": {Type: ruleengine.Enum, Members: []int64{1, 2}},
		},
		Writable:    map[string]bool{"mode": true},
		Events:      []string{"fault", "resolved"},
		EventLevels: map[string]string{"fault": "warn", "resolved": "info"},
		EventFields: map[string]map[string]ruleengine.Field{"fault": {"err": {Type: ruleengine.Int}}},
		Signatures: map[string]string{
			"property/heat": "numeric-range", "property/mode": "members",
			"event/fault/err": "err-code",
		},
	}
}

func targetFixture() Model {
	return Model{
		ProductID: "fan", Format: "ALINK_JSON", Revision: 6, Version: 1, Digest: "def", ScriptVersion: 1,
		Fields:      map[string]ruleengine.Field{"speed": {Type: ruleengine.Int, Unit: "rpm"}},
		Services:    map[string]map[string]ruleengine.Field{"run": {"value": {Type: ruleengine.Bool}}},
		Synchronous: map[string]bool{"run": false},
		Topics:      map[string]bool{"fan/+": false},
		Signatures: map[string]string{
			"property/speed": "numeric-range", "service/run/value": "boolean",
		},
	}
}

func frozenModels() Spec {
	action := func(kind ruleengine.ActionKind, id, method, arg string) ruleengine.Node {
		a := &ruleengine.Action{Kind: kind, Target: id, Method: method}
		if arg != "" {
			a.Inputs = []ruleengine.Assignment{{Key: arg}}
		}
		return ruleengine.Node{Action: a}
	}
	return Spec{
		Models:         map[string]Model{"meter": sourceFixture(), "fan": targetFixture()},
		DeviceProducts: map[string]string{"fan01": "fan"},
		Draft: Draft{Definition: ruleengine.Definition{
			Trigger: ruleengine.Trigger{Kind: ruleengine.Property, Fields: []string{"heat"}},
			Reads: []ruleengine.Read{
				{Kind: ruleengine.Point, Path: "mode"},
				{Kind: ruleengine.Latest, DeviceID: "fan01", Path: "speed"},
				{Kind: ruleengine.Output, Path: "value"},
			},
			Nodes: []ruleengine.Node{
				action(ruleengine.SetProperty, "current", "", "mode"),
				action(ruleengine.InvokeService, "fan01", "run", "value"),
				action(ruleengine.M2M, "fan01", "fan/1", ""),
			},
		}},
	}
}

func TestVerifyModelsFrozenProducts(t *testing.T) {
	t.Parallel()
	s := frozenModels()
	current := frozenModels().Models
	a := &modelAccess{tenant: "t", current: current}
	c := &Catalog{access: a}
	require.NoError(t, c.verifyModels(t.Context(), "t", s))
	// 目标也出现了来源同名字段，但它不参与源读约束的兼容性判断。
	fan := current["fan"]
	fan.Revision++
	fan.Version++
	fan.Digest = "new"
	fan.Fields["heat"] = ruleengine.Field{Type: ruleengine.Text}
	fan.Topics["unrelated/#"] = true
	current["fan"] = fan
	require.NoError(t, c.verifyModels(t.Context(), "t", s))
	assert.NotContains(t, s.Models["fan"].Fields, "heat")
	assert.EqualValues(t, 1, s.Models["fan"].Version)
	a.failure = errors.New("产品强读失败")
	require.ErrorIs(t, c.verifyModels(t.Context(), "t", s), a.failure)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, c.verifyModels(ctx, "t", s), context.Canceled)
	a.failure = nil
	delete(s.DeviceProducts, "fan01")
	require.ErrorIs(t, c.verifyModels(t.Context(), "t", s), ErrIncomplete)
	s.Draft.Definition.Reads = nil
	require.ErrorIs(t, c.verifyModels(t.Context(), "t", s), ErrIncomplete)
}

func TestVerifyModelsRejectChanges(t *testing.T) {
	t.Parallel()
	for name, alter := range map[string]func(*Model, *Model){
		"model rollback":                func(m, _ *Model) { m.Version-- },
		"config rollback":               func(m, _ *Model) { m.Revision-- },
		"same version different digest": func(m, _ *Model) { m.Digest = "altered" },
		"mismatched product":            func(m, _ *Model) { m.ProductID = "other" },
		"format":                        func(m, _ *Model) { m.Format = "RAW" },
		"missing property":              func(m, _ *Model) { delete(m.Fields, "heat") },
		"unit":                          func(m, _ *Model) { m.Fields["heat"] = ruleengine.Field{Type: ruleengine.Double, Unit: "F"} },
		"range":                         func(m, _ *Model) { m.Signatures["property/heat"] = "other" },
		"enum":                          func(m, _ *Model) { m.Fields["mode"] = ruleengine.Field{Type: ruleengine.Enum, Members: []int64{1}} },
		"read only":                     func(m, _ *Model) { m.Writable["mode"] = false },
		"latest":                        func(_, m *Model) { delete(m.Signatures, "property/speed") },
		"service sync":                  func(_, m *Model) { m.Synchronous["run"] = true },
		"service disappeared":           func(_, m *Model) { delete(m.Synchronous, "run") },
		"service input":                 func(_, m *Model) { delete(m.Services["run"], "value") },
		"topic removed":                 func(_, m *Model) { delete(m.Topics, "fan/+") },
		"topic script":                  func(_, m *Model) { m.Topics["fan/+"] = true },
		"script version":                func(_, m *Model) { m.ScriptVersion++ },
	} {
		t.Run(name, func(t *testing.T) {
			m, f := sourceFixture(), targetFixture()
			alter(&m, &f)
			a := &modelAccess{tenant: "tenant", current: map[string]Model{"meter": m, "fan": f}}
			c := &Catalog{access: a}
			require.ErrorIs(t, c.verifyModels(t.Context(), "tenant", frozenModels()), ErrIncomplete)
		})
	}
}

func TestVerifyModelTriggers(t *testing.T) {
	t.Parallel()
	source := sourceFixture()
	live := sourceFixture()
	s := Spec{}
	def := &s.Draft.Definition
	def.Trigger = ruleengine.Trigger{Kind: ruleengine.Event, EventID: "fault", Fields: []string{"resolved"}}
	def.Reads = []ruleengine.Read{{Path: "$event", Kind: ruleengine.Point}, {Path: "err", Kind: ruleengine.Point}}
	assert.True(t, compatibleModel(&s, source, live))
	live.EventLevels["resolved"] = "warn"
	assert.False(t, compatibleModel(&s, source, live))
	live = sourceFixture()
	delete(live.EventFields["fault"], "err")
	assert.False(t, compatibleModel(&s, source, live))
	live = sourceFixture()
	live.Events = live.Events[:1]
	assert.False(t, compatibleModel(&s, source, live))
	def.Trigger = ruleengine.Trigger{Kind: ruleengine.Raw, Topic: "read"}
	assert.True(t, compatibleModel(&s, source, live))
	live.ScriptVersion++
	assert.False(t, compatibleModel(&s, source, live))
	live.PublishTopics["read"] = false
	assert.False(t, compatibleModel(&s, source, live))
	source.PublishTopics["read"] = false
	assert.True(t, compatibleModel(&s, source, live))
	delete(live.PublishTopics, "read")
	assert.False(t, compatibleModel(&s, source, live))
	def.Trigger = ruleengine.Trigger{Kind: ruleengine.Aggregate, Aggregate: ruleengine.AggregateSpec{PropertyID: "heat"}}
	assert.True(t, compatibleModel(&s, source, live))
	live.Signatures["property/heat"] = "stricter"
	assert.False(t, compatibleModel(&s, source, live))
	def.Trigger = ruleengine.Trigger{Kind: ruleengine.Status}
	assert.True(t, compatibleModel(&s, source, live))
}

type modelCacheFixture struct{ *modelAccess }

func (a modelCacheFixture) CachedModel(ctx context.Context, tenant string, pinned Model) (Model, bool, error) {
	current, err := a.Model(ctx, tenant, pinned.ProductID, 0)
	return current, current.Revision == pinned.Revision, err
}

func TestVerifyModelCache(t *testing.T) {
	t.Parallel()
	s := frozenModels()
	a := &modelAccess{tenant: "t", current: frozenModels().Models}
	c := &Catalog{access: a}
	ctx := t.Context()
	require.NoError(t, c.verifyCachedModels(ctx, "t", s))
	c.access = modelCacheFixture{a}
	require.NoError(t, c.verifyCachedModels(ctx, "t", s))
	fan := a.current["fan"]
	fan.Revision++
	a.current["fan"] = fan
	require.NoError(t, c.verifyCachedModels(ctx, "t", s))
	delete(fan.Topics, "fan/+")
	require.ErrorIs(t, c.verifyCachedModels(ctx, "t", s), ErrIncomplete)
	a.failure = errors.New("配置不可用")
	require.ErrorIs(t, c.verifyCachedModels(ctx, "t", s), a.failure)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, c.verifyCachedModels(canceled, "t", s), context.Canceled)
	delete(s.DeviceProducts, "fan01")
	require.ErrorIs(t, c.verifyCachedModels(ctx, "t", s), ErrIncomplete)
	s = Spec{Models: map[string]Model{"other": sourceFixture()}}
	require.ErrorIs(t, c.verifyCachedModels(ctx, "t", s), ErrIncomplete)
}

type observationCache struct {
	Access
	model   Model
	err     error
	version int64
}

func (r *observationCache) ReadingModel(_ context.Context, _, _ string, version int64) (Model, error) {
	r.version = version
	return r.model, r.err
}

func TestVerifyModelOfObservation(t *testing.T) {
	t.Parallel()
	s := frozenModels()
	reader := &observationCache{model: sourceFixture()}
	c := &Catalog{access: reader}
	read := func(product string, version int64) error {
		return c.verifyReadingModel(t.Context(), "t", product, version, s)
	}
	require.ErrorIs(t, read("meter", 0), ErrIncomplete)
	require.ErrorIs(t, read("fan", 1), ErrIncomplete)
	require.NoError(t, read("meter", 3))
	assert.Zero(t, reader.version)
	reader.model.Version = 2
	require.NoError(t, read("meter", 2))
	assert.EqualValues(t, 2, reader.version)
	require.ErrorIs(t, read("meter", 4), ErrIncomplete)
	reader.model.Version = 4
	delete(reader.model.Fields, "mode")
	require.ErrorIs(t, read("meter", 4), ErrIncomplete)
	reader.model.Signatures["property/heat"] = "other-range"
	require.ErrorIs(t, read("meter", 4), ErrIncomplete)
	reader.err = errors.New("物模型不可用")
	require.ErrorIs(t, read("meter", 4), reader.err)
}
