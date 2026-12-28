package assets_test

import (
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/apps/simulator/assets"
	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/tsl"
)

func TestBusyFrame(t *testing.T) {
	var base []byte
	for _, v := range assets.Vectors() {
		if v.Name == "busy_padded" {
			base = v.Input
		}
	}
	require.NotEmpty(t, base)
	require.Equal(t, []byte{1, 0x7e, 1}, base[:3])
	at := 13 + int(base[3])
	require.Equal(t, byte(3), base[at-1])
	for _, cost := range []uint32{0, 1, 65537, 0xffffffff} {
		frame := assets.BusyFrame(cost)
		require.Equal(t, base[:at], frame[:at])
		require.Equal(t, cost, binary.BigEndian.Uint32(frame[at:]))
		require.Equal(t, base[at+4:], frame[at+4:])
	}
}

func TestModels(t *testing.T) {
	for profile, want := range map[string]int{"raw4": 4, "json4": 4, "json8": 8, "json16": 16, "json32": 33} {
		t.Run(profile, func(t *testing.T) {
			doc, err := assets.Model(profile)
			require.NoError(t, err)
			model, err := tsl.Parse(doc)
			require.NoError(t, err)
			require.Len(t, model.Properties, want)
			require.Equal(t, "seq", model.Properties[0].Identifier)
			require.Len(t, model.Services, 3)
			plan, err := (*tsl.Ledger)(nil).Plan(model, tsl.PlanOptions{})
			require.NoError(t, err)
			require.Empty(t, plan.Errors())
		})
	}
	_, err := assets.Model("../script")
	require.Error(t, err)
}

func TestDoubleSampleModel(t *testing.T) {
	doc, err := assets.Model("json2")
	require.NoError(t, err)
	model, err := tsl.Parse(doc)
	require.NoError(t, err)
	require.Len(t, model.Properties, 2)
	require.Equal(t, "seq", model.Properties[0].Identifier)
	require.Equal(t, tsl.TypeLong, model.Properties[0].DataType.Type)
	require.Equal(t, "temp", model.Properties[1].Identifier)
	require.Equal(t, tsl.TypeDouble, model.Properties[1].DataType.Type)
	require.Equal(t, "℃", model.Properties[1].DataType.Float.Unit)
	require.Len(t, model.Events, 20)
	require.Empty(t, model.Services)
	plan, err := (*tsl.Ledger)(nil).Plan(model, tsl.PlanOptions{})
	require.NoError(t, err)
	require.Empty(t, plan.Errors())
	_, err = tsl.Compile(model)
	require.NoError(t, err)
}

func TestVectors(t *testing.T) {
	seen := map[string]bool{}
	for _, v := range assets.Vectors() {
		require.False(t, seen[v.Name])
		seen[v.Name] = true
		require.Contains(t, assets.RawScript(), v.Function)
		if v.Invalid {
			require.Empty(t, v.Output)
			continue
		}
		switch v.Function {
		case "rawDataToProtocol":
			_, err := alink.ParseDecoded(v.Output)
			require.NoError(t, err)
			require.EqualValues(t, 1, v.Input[0])
		case "protocolToRawData":
			require.EqualValues(t, 1, v.Output[0])
		default:
			t.Fatal(v.Function)
		}
	}
	require.GreaterOrEqual(t, len(seen), 13)
}
