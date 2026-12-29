package engine

import (
	"bytes"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
)

func advancedWire(t testing.TB) []byte {
	t.Helper()
	return bytes.Replace(coldWire(t), []byte(`"formatVersion": 1`),
		[]byte(`"formatVersion": 2, "requiredCapabilities": ["runtime/2"]`), 1)
}

func TestAdvancedDefinition(t *testing.T) {
	legacy, err := ParseDefinition(coldWire(t))
	require.NoError(t, err)
	input := new(rulev1.AdvancedRuleDefinition)
	require.NoError(t, protojson.Unmarshal(advancedWire(t), input))
	d, err := AdvancedDefinition(input)
	require.NoError(t, err)
	legacy.FormatVersion = 2
	require.Equal(t, legacy, d)
	require.NotNil(t, d.Nodes[0].Window.Lateness)
	require.Zero(t, *d.Nodes[0].Window.Lateness)
	require.Equal(t, "℃", d.Reads[0].Unit)
	input.Trigger.GetProperty().Fields[0] = "other"
	input.Parameters[0].DefaultValue.Value = &rulev1.RuleValue_DoubleValue{DoubleValue: 42}
	require.Equal(t, legacy, d)
	_, err = ParseDefinition(advancedWire(t))
	require.Error(t, err)
	raw, err := proto.Marshal(input)
	require.NoError(t, err)
	old := new(rulev1.RuleDefinition)
	require.NoError(t, proto.Unmarshal(raw, old))
	_, err = Definition(old)
	require.ErrorIs(t, err, re.ErrInvalid)
}

func TestAdvancedDefinitionRejected(t *testing.T) {
	var base rulev1.AdvancedRuleDefinition
	require.NoError(t, protojson.Unmarshal(advancedWire(t), &base))
	for _, caps := range [][]string{nil, {""}, {"runtime/1"}, {"RUNTIME/2"}, {"runtime/2", "runtime/2"}} {
		input := proto.CloneOf(&base)
		input.RequiredCapabilities = caps
		_, err := AdvancedDefinition(input)
		require.ErrorIs(t, err, re.ErrInvalid)
	}
	for _, edit := range []func(*rulev1.AdvancedRuleDefinition){
		func(v *rulev1.AdvancedRuleDefinition) { v.FormatVersion = 1 },
		func(v *rulev1.AdvancedRuleDefinition) { v.FormatVersion = 3 },
		func(v *rulev1.AdvancedRuleDefinition) { v.EntryId = "" },
		func(v *rulev1.AdvancedRuleDefinition) { v.Trigger = nil },
		func(v *rulev1.AdvancedRuleDefinition) { v.Nodes = nil },
		func(v *rulev1.AdvancedRuleDefinition) { v.Nodes[0] = nil },
		func(v *rulev1.AdvancedRuleDefinition) { v.ProtoReflect().SetUnknown([]byte{0xf8, 0x07, 1}) },
		func(v *rulev1.AdvancedRuleDefinition) { v.Nodes[0].ProtoReflect().SetUnknown([]byte{0xf8, 0x07, 1}) },
	} {
		input := proto.CloneOf(&base)
		edit(input)
		_, err := AdvancedDefinition(input)
		require.ErrorIs(t, err, re.ErrInvalid)
	}
	base.EntryId = strings.Repeat("x", maxDefinition)
	_, err := AdvancedDefinition(&base)
	require.ErrorIs(t, err, re.ErrBudget)
}

func FuzzAdvancedDefinition(f *testing.F) {
	var v rulev1.AdvancedRuleDefinition
	wire(f, &v, string(advancedWire(f)))
	b, err := proto.Marshal(&v)
	require.NoError(f, err)
	f.Add(b)
	f.Add(append(bytes.Clone(b), 0xf8, 0x07, 1))
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > maxDefinition+1 {
			return
		}
		input := new(rulev1.AdvancedRuleDefinition)
		if (proto.UnmarshalOptions{RecursionLimit: 32}).Unmarshal(data, input) != nil {
			return
		}
		d, err := AdvancedDefinition(input)
		if err != nil {
			return
		}
		require.Equal(t, 2, d.FormatVersion)
		require.Equal(t, []string{re.RuntimeV2}, input.RequiredCapabilities)
		encoded, err := proto.MarshalOptions{Deterministic: true}.Marshal(input)
		require.NoError(t, err)
		require.LessOrEqual(t, len(encoded), maxDefinition)
		again := new(rulev1.AdvancedRuleDefinition)
		require.NoError(t, proto.Unmarshal(encoded, again))
		roundTrip, err := AdvancedDefinition(again)
		require.NoError(t, err)
		require.Equal(t, d, roundTrip)
		plan, ds := re.Compile(t.Context(), d, re.Schema{}, re.Capabilities{})
		require.Nil(t, plan)
		require.NotEmpty(t, ds)
	})
}
