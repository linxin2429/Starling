package data

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/pkg/productclient"
	"github.com/linxin2429/Starling/protocol/tsl"
	"github.com/linxin2429/Starling/services/alarm/internal/biz"
	"github.com/linxin2429/Starling/services/alarm/internal/testutil"
)

func cabinet(t *testing.T) *productv1.ResolveThingModelResponse {
	t.Helper()
	level := tsl.DataType{Type: tsl.TypeEnum, Enum: &tsl.EnumSpecs{Items: []tsl.EnumItem{{Value: 1, Label: "高"}, {Value: 2, Label: "低"}}}}
	speed := tsl.DataType{Type: tsl.TypeInt, Int: &tsl.IntSpecs{Unit: "rpm", Min: new(int64(0)), Max: new(int64(120))}}
	event := tsl.Event{Identifier: "abnormal", Name: "故障", Level: tsl.LevelAlert, Outputs: []tsl.Field{
		{Identifier: "level", Name: "等级", DataType: level},
		{Identifier: "speed", Name: "速度", DataType: speed},
		{Identifier: "active", Name: "运转", DataType: tsl.DataType{Type: tsl.TypeBool}},
		{Identifier: "part", Name: "零部件", DataType: tsl.DataType{Type: tsl.TypeText, Text: &tsl.TextSpecs{MaxLength: 3}}},
	}}
	numeric := tsl.DataType{Type: tsl.TypeDouble, Float: &tsl.FloatSpecs{Unit: "°C", Min: new(-35.0), Max: new(50.0)}}
	doc := tsl.Model{
		Properties: []tsl.Property{
			{Identifier: "temperature", Name: "温度", DataType: numeric, AccessMode: tsl.ReadOnly},
			{Identifier: "status", Name: "状态", DataType: level, AccessMode: tsl.ReadOnly},
		},
		Events: []tsl.Event{event},
		Modules: []tsl.Module{{
			Identifier: "pump", Name: "泵", Events: []tsl.Event{event},
			Properties: []tsl.Property{{Identifier: "speed", Name: "转速", DataType: speed, AccessMode: tsl.ReadOnly}},
		}},
	}
	body, err := doc.Marshal()
	require.NoError(t, err)
	return &productv1.ResolveThingModelResponse{Version: 1, Content: string(body), ContentSha256: tsl.Digest(body)}
}

func TestDocument(t *testing.T) {
	f := testutil.New()
	doc := cabinet(t)
	base := f.Definition().Spec
	require.NoError(t, checkDocument(doc, base))
	doc.Version = 2
	require.ErrorIs(t, checkDocument(doc, base), biz.ErrHistory)
	doc.Version = 1
	doc.Content += " "
	require.ErrorIs(t, checkDocument(doc, base), biz.ErrHistory)
	doc.Content, doc.ContentSha256 = "x", tsl.Digest([]byte("x"))
	require.ErrorIs(t, checkDocument(doc, base), biz.ErrHistory)
	doc = cabinet(t)
	for _, tc := range []struct {
		identifier, unit string
		value            float64
		valid            bool
	}{
		{"pump:speed", "rpm", 90, true},
		{"pump:speed", "rpm", -1, false},
		{"pump:speed", "rpm", 140, false},
		{"pump:speed", "", 5, false},
		{"unknown:speed", "rpm", 90, false},
		{"temperature", "°C", -36, false},
		{"temperature", "°C", 60, false},
		{"temperature", "m", 5, false},
		{"unknown", "m", 0, false},
		{"status", "", 5, false},
	} {
		probe := base
		probe.Identifier, probe.Unit = tc.identifier, tc.unit
		probe.Parameters.Threshold = &tc.value
		require.Equal(t, tc.valid, checkDocument(doc, probe) == nil, "%+v", tc)
	}
	base.Overrides = []biz.Override{{DeviceID: f.Device, Parameters: &biz.Parameters{Threshold: new(70.0)}}}
	require.ErrorIs(t, checkDocument(doc, base), biz.ErrOverride)
	base.Kind, base.Aggregate = biz.Aggregate, &biz.Window{Operation: "SUM"}
	require.NoError(t, checkDocument(doc, base))
	base.Aggregate.Operation = "COUNT"
	require.ErrorIs(t, checkDocument(doc, base), biz.ErrPolicy)
	base.Unit = ""
	require.NoError(t, checkDocument(doc, base))
	base.Kind, base.Aggregate = biz.Missing, nil
	require.NoError(t, checkDocument(doc, base))
	base.Kind = biz.Offline
	require.NoError(t, checkDocument(doc, base))
}

func TestEvents(t *testing.T) {
	doc := cabinet(t)
	s := biz.Spec{
		Kind: biz.Event, Identifier: "abnormal", ClearEvent: "pump:abnormal", ModelVersion: 1,
		Dimensions: []biz.Dimension{
			{Identifier: "level", Type: "ENUM", Values: []string{"1", "2"}},
			{Identifier: "speed", Type: "INT", Minimum: 0, Maximum: 10},
			{Identifier: "active", Type: "BOOL"},
			{Identifier: "module", Constant: "A"},
		},
		EventParameters: map[string]string{"part": "ABC", "active": "true", "level": "1", "speed": "0"},
	}
	require.NoError(t, checkDocument(doc, s))
	for _, tc := range []struct{ k, v string }{
		{"active", "1"},
		{"active", "TRUE"},
		{"part", "ABCD"},
		{"level", "3"},
		{"level", "01"},
		{"speed", "200"},
		{"speed", "1.2"},
		{"other", "X"},
	} {
		probe := s
		probe.EventParameters = map[string]string{tc.k: tc.v}
		require.ErrorIs(t, checkDocument(doc, probe), biz.ErrPolicy, "%+v", tc)
	}
	for _, tc := range []biz.Dimension{
		{Identifier: "level", Type: "ENUM", Values: []string{"0"}},
		{Identifier: "unknown", Type: "BOOL"},
		{Identifier: "level", Type: "INT"},
		{Identifier: "part", Type: "ENUM", Values: []string{"1"}},
	} {
		probe := s
		probe.Dimensions = []biz.Dimension{tc}
		require.ErrorIs(t, checkDocument(doc, probe), biz.ErrPolicy)
	}
	s.ClearEvent = "pump:other"
	require.ErrorIs(t, checkDocument(doc, s), biz.ErrPolicy)
	s.Identifier = "other:abnormal"
	require.ErrorIs(t, checkDocument(doc, s), biz.ErrPolicy)
}

func TestDefinition(t *testing.T) {
	f := testutil.New()
	ctx := caller(t)
	spec := f.Definition().Spec
	tenant := f.User.TenantID
	config := &productv1.ProductConfig{
		TenantId: tenant, ProductId: f.Product, State: productv1.Product_STATE_PUBLISHED, ThingModelVersion: 3, ProductKey: "cabinet",
	}
	doc := cabinet(t)
	scope := biz.Scope{SubjectType: principal.TypeUser, DataScope: principal.ScopeOrgAndBelow, OrgTreeVersion: 31}
	current := &devicev1.DeviceTarget{ProductId: f.Product, DeviceId: f.Device, Disabled: new(false)}
	items := []*devicev1.DeviceTarget{current}
	conn := fakeRPC(func(req any) proto.Message {
		switch q := req.(type) {
		case *productv1.ResolveProductConfigRequest:
			require.Equal(t, tenant, q.GetProduct().GetTenantId())
			require.Equal(t, f.Product, q.GetProduct().GetProductId())
			return config
		case *productv1.ResolveThingModelRequest:
			require.Equal(t, tenant, q.GetProduct().GetTenantId())
			require.Equal(t, int64(1), q.GetVersion())
			return doc
		case *devicev1.ResolveDeviceTargetsRequest:
			require.Equal(t, int64(31), q.GetExpectedOrgTreeVersion())
			require.True(t, q.GetRequireCurrentScope())
			return &devicev1.ResolveDeviceTargetsResponse{Targets: items}
		}
		return nil
	})
	c := Clients{Product: productclient.New(conn), Device: devicev1.NewInternalServiceClient(conn)}
	check := func() (biz.Population, error) { return c.VerifyDefinition(ctx, tenant, scope, spec) }
	got, err := check()
	require.NoError(t, err)
	require.Equal(t, int64(1), got.Objects)
	current.Disabled = new(true)
	_, err = check()
	require.ErrorIs(t, err, biz.ErrPolicy)
	current.Disabled = new(false)
	other := &devicev1.DeviceTarget{ProductId: idgen.NewString(), DeviceId: idgen.NewString(), Disabled: new(false)}
	disabled := &devicev1.DeviceTarget{ProductId: f.Product, DeviceId: idgen.NewString(), Disabled: new(true)}
	items = []*devicev1.DeviceTarget{other, disabled, current}
	spec.DeviceIDs, spec.GroupID = nil, idgen.NewString()
	got, err = check()
	require.NoError(t, err)
	require.Equal(t, biz.Population{Objects: 1, Disabled: 1, DifferentProduct: 1}, got)
	spec.GroupID = ""
	spec.Overrides = []biz.Override{{DeviceID: idgen.NewString(), Parameters: &biz.Parameters{Threshold: new(7.0)}}}
	_, err = check()
	require.ErrorIs(t, err, biz.ErrPolicy)
	config.TenantId = idgen.NewString()
	_, err = check()
	require.ErrorIs(t, err, biz.ErrPolicy)
	spec.Kind = biz.Platform
	_, err = check()
	require.NoError(t, err)
}

func TestVisible(t *testing.T) {
	f := testutil.New()
	first := &devicev1.DeviceTarget{DeviceId: f.Device, ProductId: f.Product, Disabled: new(false)}
	second := &devicev1.DeviceTarget{DeviceId: idgen.NewString(), ProductId: f.Product, Disabled: new(false)}
	next := ""
	conn := fakeRPC(func(req any) proto.Message {
		q, ok := req.(*devicev1.ResolveDeviceTargetsRequest)
		require.True(t, ok)
		require.Equal(t, "user:"+f.User.ID, q.GetScope().GetCreator())
		if q.GetPageToken() == "" {
			return &devicev1.ResolveDeviceTargetsResponse{Targets: []*devicev1.DeviceTarget{first}, NextPageToken: "next"}
		}
		return &devicev1.ResolveDeviceTargetsResponse{Targets: []*devicev1.DeviceTarget{second}, NextPageToken: next}
	})
	c := Clients{Device: devicev1.NewInternalServiceClient(conn)}
	live := true
	scope := biz.Scope{
		SubjectType: principal.TypeUser, DataScope: principal.ScopeSelf, Grant: biz.Grant{AuthorizerID: f.User.ID},
		Current: func() bool { return live },
	}
	ids := []string{first.GetDeviceId(), second.GetDeviceId()}
	check := func() ([]string, error) { return c.Visible(caller(t), f.User.TenantID, scope, ids) }
	result, err := check()
	require.NoError(t, err)
	require.Equal(t, ids, result)
	live = false
	_, err = check()
	require.ErrorIs(t, err, biz.ErrUnavailable)
	live = true
	next = "next"
	_, err = check()
	require.ErrorIs(t, err, biz.ErrUnavailable)
	next = ""
	first.Disabled = nil
	_, err = check()
	require.ErrorIs(t, err, biz.ErrUnavailable)
	first.Disabled = new(false)
	second.DeviceId = f.Device
	_, err = check()
	require.ErrorIs(t, err, biz.ErrUnavailable)
}

func TestSilenceTargets(t *testing.T) {
	f := testutil.New()
	ctx := caller(t)
	tenant, spec := f.User.TenantID, f.Definition().Spec
	scope := biz.Scope{SubjectType: principal.TypeUser, DataScope: principal.ScopeAll}
	current := &devicev1.DeviceTarget{ProductId: f.Product, DeviceId: f.Device, Disabled: new(false)}
	c := Clients{Device: devicev1.NewInternalServiceClient(fakeRPC(func(req any) proto.Message {
		q := req.(*devicev1.ResolveDeviceTargetsRequest)
		if spec.GroupID != "" {
			require.Equal(t, "deviceGroups/"+spec.GroupID, q.GetGroup())
		} else {
			require.Equal(t, []string{f.Device}, q.GetDeviceIds().GetDeviceIds())
		}
		return &devicev1.ResolveDeviceTargetsResponse{Targets: []*devicev1.DeviceTarget{current}}
	}))}
	check := func() error { return c.VerifySilence(ctx, tenant, scope, spec, []string{f.Device}) }
	require.NoError(t, check())
	spec.GroupID, spec.DeviceIDs = idgen.NewString(), nil
	require.NoError(t, check())
	current.ProductId = idgen.NewString()
	require.ErrorIs(t, check(), biz.ErrPolicy)
	current.ProductId, current.Disabled = f.Product, new(true)
	require.ErrorIs(t, check(), biz.ErrPolicy)
	current.Disabled = nil
	require.ErrorIs(t, check(), biz.ErrUnavailable)
	current.Disabled, current.DeviceId = new(false), idgen.NewString()
	require.ErrorIs(t, check(), biz.ErrPolicy)
}
