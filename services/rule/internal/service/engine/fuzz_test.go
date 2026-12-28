package engine

import (
	"bytes"
	"os"
	"testing"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	rulev1 "github.com/linxin2429/Starling/api/gen/go/iot/rule/v1"
	re "github.com/linxin2429/Starling/pkg/ruleengine"
)

func coldWire(t testing.TB) []byte {
	t.Helper()
	data, err := os.ReadFile("testdata/cold.json")
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func FuzzDefinition(f *testing.F) {
	cold := coldWire(f)
	f.Add(false, cold)
	var v rulev1.RuleDefinition
	if err := protojson.Unmarshal(cold, &v); err != nil {
		f.Fatal(err)
	}
	binary, err := proto.Marshal(&v)
	if err != nil {
		f.Fatal(err)
	}
	f.Add(true, binary)
	f.Add(false, []byte(`{"formatVersion":1,"formatVersion":1}`))
	f.Add(true, []byte{0, 1, 2, 3})
	f.Fuzz(func(t *testing.T, wire bool, data []byte) {
		if len(data) > maxDefinition+1 {
			return
		}
		var d re.Definition
		var err error
		if wire {
			var v rulev1.RuleDefinition
			options := proto.UnmarshalOptions{RecursionLimit: 32}
			if options.Unmarshal(data, &v) != nil {
				return
			}
			d, err = Definition(&v)
		} else {
			d, err = ParseDefinition(data)
		}
		if err != nil {
			return
		}
		caps := re.Capabilities{Managed: true}
		p, ds := re.Compile(t.Context(), d, re.Schema{}, caps)
		if len(ds) > 0 {
			if p != nil {
				t.Fatal("invalid plan")
			}
			return
		}
		copyPlan, ds := re.Compile(t.Context(), p.Definition(), re.Schema{}, caps)
		if len(ds) != 0 || !bytes.Equal(copyPlan.Canonical(), p.Canonical()) {
			t.Fatal("unstable plan")
		}
	})
}

func FuzzParameters(f *testing.F) {
	f.Add([]byte(`{"key":"v","value":{"intValue":"9007199254740993"}}`))
	f.Add([]byte(`{"key":"v","value":{"boolValue":false}}`))
	f.Add([]byte(`{"key":"v","value":{"doubleValue":"NaN"}}`))
	f.Add([]byte(`{"key":"v","value":{"durationValue":"0.000001s"}}`))
	f.Fuzz(func(t *testing.T, b []byte) {
		if len(b) > maxDefinition {
			return
		}
		var v rulev1.RuleParameterValue
		opts := protojson.UnmarshalOptions{RecursionLimit: 16}
		if opts.Unmarshal(b, &v) != nil {
			return
		}
		result, err := Parameters([]*rulev1.RuleParameterValue{&v})
		if err != nil {
			return
		}
		if len(result) != 1 || !result[v.Key].Valid() {
			t.Fatal("invalid parameter accepted")
		}
		if _, err := Parameters([]*rulev1.RuleParameterValue{&v, &v}); err == nil {
			t.Fatal("duplicate")
		}
	})
}
