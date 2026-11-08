package lwm2m

import (
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestKindString(t *testing.T) {
	tests := map[Kind]string{
		KindRaw: "raw", KindString: "string", KindInteger: "integer", KindUnsigned: "unsigned",
		KindFloat: "float", KindBoolean: "boolean", KindOpaque: "opaque", KindTime: "time",
		KindObjlnk: "objlnk", Kind(99): "kind(99)",
	}
	for k, want := range tests {
		assert.Equal(t, want, k.String())
	}
}

func TestValueAsString(t *testing.T) {
	tests := []struct {
		v    Value
		want string
	}{
		{StringValue("abc"), "abc"},
		{IntValue(-7), "-7"},
		{Value{Kind: KindUnsigned, Uint: math.MaxUint64}, "18446744073709551615"},
		{FloatValue(1.5), "1.5"},
		{BoolValue(true), "1"},
		{BoolValue(false), "0"},
		{TimeValue(time.Unix(1700000000, 900)), "1700000000"},
		{ObjlnkValue(3, 1), "3:1"},
		{OpaqueValue([]byte("xy")), "xy"},
		{Value{Kind: KindRaw, Bytes: []byte("raw")}, "raw"},
	}
	for _, tt := range tests {
		assert.Equal(t, tt.want, tt.v.AsString(), tt.v.Kind.String())
	}
}

func TestValueAsInt(t *testing.T) {
	tests := []struct {
		name    string
		v       Value
		want    int64
		wantErr bool
	}{
		{"integer", IntValue(-5), -5, false},
		{"unsigned", Value{Kind: KindUnsigned, Uint: 9}, 9, false},
		{"unsigned-overflow", Value{Kind: KindUnsigned, Uint: math.MaxUint64}, 0, true},
		{"time", TimeValue(time.Unix(100, 0)), 100, false},
		{"float-integral", FloatValue(42), 42, false},
		{"float-fraction", FloatValue(1.5), 0, true},
		{"string", StringValue(" 12 "), 12, false},
		{"string-bad", StringValue("x"), 0, true},
		{"raw-1", Value{Kind: KindRaw, Bytes: []byte{0xff}}, -1, false},
		{"raw-2", Value{Kind: KindRaw, Bytes: []byte{0x04, 0x00}}, 1024, false},
		{"raw-4", Value{Kind: KindRaw, Bytes: []byte{0xff, 0xff, 0xff, 0xfe}}, -2, false},
		{"raw-8", Value{Kind: KindRaw, Bytes: []byte{0, 0, 0, 1, 0, 0, 0, 0}}, 1 << 32, false},
		{"raw-3", Value{Kind: KindRaw, Bytes: []byte{1, 2, 3}}, 0, true},
		{"bool", BoolValue(true), 0, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.v.AsInt()
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestValueAsUint(t *testing.T) {
	tests := []struct {
		name    string
		v       Value
		want    uint64
		wantErr bool
	}{
		{"unsigned", Value{Kind: KindUnsigned, Uint: math.MaxUint64}, math.MaxUint64, false},
		{"raw-8", Value{Kind: KindRaw, Bytes: []byte{0x80, 0, 0, 0, 0, 0, 0, 0}}, 1 << 63, false},
		{"raw-1", Value{Kind: KindRaw, Bytes: []byte{0xff}}, 255, false},
		{"raw-3", Value{Kind: KindRaw, Bytes: []byte{1, 2, 3}}, 0, true},
		{"string", StringValue("18446744073709551615"), math.MaxUint64, false},
		{"string-bad", StringValue("-1"), 0, true},
		{"integer", IntValue(7), 7, false},
		{"negative", IntValue(-7), 0, true},
		{"bool", BoolValue(true), 0, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.v.AsUint()
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestValueAsFloat(t *testing.T) {
	tests := []struct {
		name    string
		v       Value
		want    float64
		wantErr bool
	}{
		{"float", FloatValue(2.5), 2.5, false},
		{"integer", IntValue(3), 3, false},
		{"unsigned", Value{Kind: KindUnsigned, Uint: 4}, 4, false},
		{"string", StringValue("3.25"), 3.25, false},
		{"string-bad", StringValue("pi"), 0, true},
		{"raw-4", Value{Kind: KindRaw, Bytes: []byte{0x40, 0x20, 0x00, 0x00}}, 2.5, false},
		{"raw-8", Value{Kind: KindRaw, Bytes: []byte{0x40, 0x04, 0, 0, 0, 0, 0, 0}}, 2.5, false},
		{"raw-2", Value{Kind: KindRaw, Bytes: []byte{1, 2}}, 0, true},
		{"bool", BoolValue(true), 0, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.v.AsFloat()
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.InDelta(t, tt.want, got, 1e-12)
		})
	}
}

func TestValueAsBool(t *testing.T) {
	tests := []struct {
		name    string
		v       Value
		want    bool
		wantErr bool
	}{
		{"bool", BoolValue(true), true, false},
		{"raw-1", Value{Kind: KindRaw, Bytes: []byte{1}}, true, false},
		{"raw-0", Value{Kind: KindRaw, Bytes: []byte{0}}, false, false},
		{"raw-2", Value{Kind: KindRaw, Bytes: []byte{2}}, false, true},
		{"string", StringValue("true"), true, false},
		{"string-bad", StringValue("yes"), false, true},
		{"integer", IntValue(0), false, false},
		{"integer-bad", IntValue(2), false, true},
		{"float", FloatValue(1), false, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.v.AsBool()
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestValueAsObjlnkAndBytes(t *testing.T) {
	o, err := Value{Kind: KindRaw, Bytes: []byte{0, 3, 0, 1}}.AsObjlnk()
	require.NoError(t, err)
	assert.Equal(t, Objlnk{ObjectID: 3, InstanceID: 1}, o)
	o, err = StringValue("5:7").AsObjlnk()
	require.NoError(t, err)
	assert.Equal(t, Objlnk{ObjectID: 5, InstanceID: 7}, o)
	o, err = ObjlnkValue(9, 9).AsObjlnk()
	require.NoError(t, err)
	assert.Equal(t, Objlnk{ObjectID: 9, InstanceID: 9}, o)
	_, err = Value{Kind: KindRaw, Bytes: []byte{1}}.AsObjlnk()
	require.Error(t, err)
	_, err = StringValue("5").AsObjlnk()
	require.Error(t, err)
	_, err = IntValue(1).AsObjlnk()
	require.Error(t, err)

	src := []byte{1, 2}
	b := OpaqueValue(src).AsBytes()
	src[0] = 9
	assert.Equal(t, []byte{1, 2}, b, "OpaqueValue 应复制输入")
	assert.Equal(t, []byte("12"), IntValue(12).AsBytes())
}
