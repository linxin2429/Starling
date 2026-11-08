package lwm2m

import (
	"bytes"
	"encoding/hex"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
)

// deviceTLV 是 OMA-TS-LightweightM2M_Core 1.1 §7.4.3 中 Device 对象实例的 TLV 示例。
const deviceTLV = "C800144F70656E204D6F62696C6520416C6C69616E6365" +
	"C801164C69676874776569676874204D324D20436C69656E74" +
	"C80209333435303030313233" +
	"C303312E30" +
	"86064100014101 05" +
	"88070842000ED842011388" +
	"870841007D42010384" +
	"C10964" +
	"C10A0F" +
	"830B410000" +
	"C40D5182428F" +
	"C60E2B30323A3030" +
	"C11055"

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(strings.ReplaceAll(s, " ", ""))
	require.NoError(t, err)
	return b
}

// deviceRecords 是与 deviceTLV 对应的带类型记录。
func deviceRecords() []Record {
	r := func(p Path, v Value) Record { return Record{Path: p, Value: v} }
	return []Record{
		r(MustPath(3, 0, 0), StringValue("Open Mobile Alliance")),
		r(MustPath(3, 0, 1), StringValue("Lightweight M2M Client")),
		r(MustPath(3, 0, 2), StringValue("345000123")),
		r(MustPath(3, 0, 3), StringValue("1.0")),
		r(MustPath(3, 0, 6, 0), IntValue(1)),
		r(MustPath(3, 0, 6, 1), IntValue(5)),
		r(MustPath(3, 0, 7, 0), IntValue(3800)),
		r(MustPath(3, 0, 7, 1), IntValue(5000)),
		r(MustPath(3, 0, 8, 0), IntValue(125)),
		r(MustPath(3, 0, 8, 1), IntValue(900)),
		r(MustPath(3, 0, 9), IntValue(100)),
		r(MustPath(3, 0, 10), IntValue(15)),
		r(MustPath(3, 0, 11, 0), IntValue(0)),
		r(MustPath(3, 0, 13), TimeValue(time.Unix(1367491215, 0))),
		r(MustPath(3, 0, 14), StringValue("+02:00")),
		r(MustPath(3, 0, 16), StringValue("U")),
	}
}

func TestEncodeTLVSpecExample(t *testing.T) {
	got, err := EncodeTLV(MustPath(3, 0), deviceRecords())
	require.NoError(t, err)
	assert.Equal(t, mustHex(t, deviceTLV), got)
}

func TestDecodeTLVSpecExample(t *testing.T) {
	recs, err := DecodeTLV(MustPath(3, 0), mustHex(t, deviceTLV))
	require.NoError(t, err)
	want := deviceRecords()
	require.Len(t, recs, len(want))
	for i, w := range want {
		assert.Equal(t, w.Path, recs[i].Path)
		assert.Equal(t, KindRaw, recs[i].Value.Kind)
		switch w.Value.Kind {
		case KindString:
			assert.Equal(t, w.Value.Str, recs[i].Value.AsString())
		default:
			wantInt, _ := w.Value.AsInt()
			gotInt, err := recs[i].Value.AsInt()
			require.NoError(t, err)
			assert.Equal(t, wantInt, gotInt, w.Path.String())
		}
	}
}

func TestTLVRoundTrip(t *testing.T) {
	long := bytes.Repeat([]byte{'a'}, 300)
	huge := bytes.Repeat([]byte{'b'}, 70000)
	tests := []struct {
		name string
		base Path
		recs []Record
	}{
		{"single-resource", MustPath(3, 0, 14), []Record{{MustPath(3, 0, 14), StringValue("+08:00")}}},
		{"resource-instance", MustPath(3, 0, 6, 2), []Record{{MustPath(3, 0, 6, 2), IntValue(-1)}}},
		{"multi-resource", MustPath(3, 0, 7), []Record{
			{MustPath(3, 0, 7, 0), IntValue(1)}, {MustPath(3, 0, 7, 300), IntValue(70000)},
		}},
		{"object", MustPath(3442), []Record{
			{MustPath(3442, 0, 110), StringValue("x")},
			{MustPath(3442, 0, 1120, 0), IntValue(1 << 40)},
			{MustPath(3442, 1, 140), BoolValue(true)},
			{MustPath(3442, 1, 150), OpaqueValue(long)},
			{MustPath(3442, 1, 151), OpaqueValue(huge)},
		}},
		{"typed", MustPath(3442, 0), []Record{
			{MustPath(3442, 0, 125), Value{Kind: KindUnsigned, Uint: 1 << 63}},
			{MustPath(3442, 0, 126), Value{Kind: KindUnsigned, Uint: 300}},
			{MustPath(3442, 0, 127), Value{Kind: KindUnsigned, Uint: 70000}},
			{MustPath(3442, 0, 128), Value{Kind: KindUnsigned, Uint: 7}},
			{MustPath(3442, 0, 130), FloatValue(2.5)},
			{MustPath(3442, 0, 131), FloatValue(3.14159)},
			{MustPath(3442, 0, 140), BoolValue(false)},
			{MustPath(3442, 0, 170), ObjlnkValue(3, 0)},
			{MustPath(3442, 0, 171), Value{Kind: KindRaw, Bytes: []byte{9}}},
			{MustPath(3442, 0, 172), IntValue(-1 << 40)},
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			b, err := EncodeTLV(tt.base, tt.recs)
			require.NoError(t, err)
			got, err := DecodeTLV(tt.base, b)
			require.NoError(t, err)
			require.Len(t, got, len(tt.recs))
			for i, want := range tt.recs {
				assert.Equal(t, want.Path, got[i].Path)
				wantRaw, err := tlvValueBytes(want.Value)
				require.NoError(t, err)
				assert.Equal(t, wantRaw, got[i].Value.Bytes, want.Path.String())
			}
		})
	}
}

func TestTLVTypedValues(t *testing.T) {
	b, err := EncodeTLV(MustPath(1, 0), []Record{
		{MustPath(1, 0, 1), FloatValue(3.14159)},
		{MustPath(1, 0, 2), Value{Kind: KindUnsigned, Uint: 1 << 63}},
	})
	require.NoError(t, err)
	recs, err := DecodeTLV(MustPath(1, 0), b)
	require.NoError(t, err)
	f, err := recs[0].Value.AsFloat()
	require.NoError(t, err)
	assert.InDelta(t, 3.14159, f, 1e-12)
	u, err := recs[1].Value.AsUint()
	require.NoError(t, err)
	assert.Equal(t, uint64(1<<63), u)
}

func TestDecodeTLVObjectInstanceWrapper(t *testing.T) {
	inner, err := EncodeTLV(MustPath(3, 0), []Record{{MustPath(3, 0, 9), IntValue(80)}})
	require.NoError(t, err)
	var buf bytes.Buffer
	require.NoError(t, writeTLV(&buf, tlvObjectInstance, 0, inner))
	for _, base := range []Path{MustPath(3), MustPath(3, 0)} {
		recs, err := DecodeTLV(base, buf.Bytes())
		require.NoError(t, err, base.String())
		require.Len(t, recs, 1)
		assert.Equal(t, MustPath(3, 0, 9), recs[0].Path)
	}
}

func TestDecodeTLVErrors(t *testing.T) {
	var objInst bytes.Buffer
	require.NoError(t, writeTLV(&objInst, tlvObjectInstance, 1, mustHex(t, "C10964")))
	var badObjInst bytes.Buffer
	require.NoError(t, writeTLV(&badObjInst, tlvObjectInstance, 0, mustHex(t, "410001")))
	var badMulti bytes.Buffer
	require.NoError(t, writeTLV(&badMulti, tlvMultipleResource, 6, mustHex(t, "C10964")))
	tests := []struct {
		name string
		base Path
		data []byte
	}{
		{"root", MustPath(), mustHex(t, "C10964")},
		{"truncated-id", MustPath(3, 0), []byte{0xE1, 0x00}},
		{"truncated-length", MustPath(3, 0), []byte{0xD0, 0x09, 0x01}},
		{"truncated-value", MustPath(3, 0), mustHex(t, "C30964")},
		{"instance-under-resource", MustPath(3, 0, 9), objInst.Bytes()},
		{"instance-id-mismatch", MustPath(3, 0), objInst.Bytes()},
		{"instance-with-resource-instance", MustPath(3), badObjInst.Bytes()},
		{"multi-with-resource", MustPath(3, 0), badMulti.Bytes()},
		{"resource-under-object", MustPath(3), mustHex(t, "C10964")},
		{"resource-id-mismatch", MustPath(3, 0, 10), mustHex(t, "C10964")},
		{"resource-instance-under-instance", MustPath(3, 0), mustHex(t, "410001")},
		{"resource-instance-id-mismatch", MustPath(3, 0, 6, 2), mustHex(t, "410001")},
		{"nested-truncated", MustPath(3, 0), mustHex(t, "8206C3")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := DecodeTLV(tt.base, tt.data)
			require.Error(t, err)
			assert.True(t, errorx.IsCode(err, errorx.CodeInvalidArgument), "%v", err)
		})
	}
}

func TestDecodeTLVResourceInstanceTopLevel(t *testing.T) {
	recs, err := DecodeTLV(MustPath(3, 0, 6), mustHex(t, "410001410105"))
	require.NoError(t, err)
	require.Len(t, recs, 2)
	assert.Equal(t, MustPath(3, 0, 6, 1), recs[1].Path)
	recs, err = DecodeTLV(MustPath(3, 0, 6, 1), mustHex(t, "410105"))
	require.NoError(t, err)
	assert.Equal(t, MustPath(3, 0, 6, 1), recs[0].Path)
}

func TestEncodeTLVErrors(t *testing.T) {
	tests := []struct {
		name string
		base Path
		recs []Record
	}{
		{"outside-base", MustPath(3, 0), []Record{{MustPath(3, 1, 0), IntValue(1)}}},
		{"not-resource", MustPath(3), []Record{{MustPath(3, 0), IntValue(1)}}},
		{"root", MustPath(), []Record{{MustPath(3, 0, 0), IntValue(1)}}},
		{"resource-instance-multi", MustPath(3, 0, 6, 0), []Record{
			{MustPath(3, 0, 6, 0), IntValue(1)}, {MustPath(3, 0, 6, 0), IntValue(2)},
		}},
		{"duplicate-resource", MustPath(3, 0), []Record{
			{MustPath(3, 0, 1), IntValue(1)}, {MustPath(3, 0, 1), IntValue(2)},
		}},
		{"mixed-multi", MustPath(3, 0), []Record{
			{MustPath(3, 0, 6, 0), IntValue(1)}, {MustPath(3, 0, 6), IntValue(2)},
		}},
		{"unknown-kind", MustPath(3, 0, 1), []Record{{MustPath(3, 0, 1), Value{Kind: Kind(99)}}}},
		{"unknown-kind-instance", MustPath(3, 0, 6, 0), []Record{{MustPath(3, 0, 6, 0), Value{Kind: Kind(99)}}}},
		{"unknown-kind-multi", MustPath(3, 0, 6), []Record{{MustPath(3, 0, 6, 0), Value{Kind: Kind(99)}}}},
		{"unknown-kind-object", MustPath(3), []Record{{MustPath(3, 0, 6), Value{Kind: Kind(99)}}}},
		{"too-long", MustPath(3, 0, 1), []Record{{MustPath(3, 0, 1), OpaqueValue(make([]byte, tlvMaxLength+1))}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := EncodeTLV(tt.base, tt.recs)
			require.Error(t, err)
		})
	}
}

// FuzzDecodeTLV 验证任意输入不会 panic；能解码且能重新编码的输入，往返后记录一致。
func FuzzDecodeTLV(f *testing.F) {
	f.Add(2, []byte(nil))
	f.Add(2, mustHexF(deviceTLV))
	f.Add(1, mustHexF("080003C10964"))
	f.Add(3, mustHexF("86064100014101 05"))
	f.Add(4, mustHexF("410105"))
	f.Add(2, []byte{0xFF, 0xFF, 0xFF, 0xFF, 0xFF})
	f.Fuzz(func(t *testing.T, depth int, data []byte) {
		ids := []int{3, 0, 6, 1}
		if depth < 0 {
			depth = -depth
		}
		base := MustPath(ids[:depth%5]...)
		recs, err := DecodeTLV(base, data)
		if err != nil {
			return
		}
		enc, err := EncodeTLV(base, recs)
		if err != nil {
			return
		}
		again, err := DecodeTLV(base, enc)
		require.NoError(t, err)
		require.Equal(t, recs, again)
	})
}

func mustHexF(s string) []byte {
	b, err := hex.DecodeString(strings.ReplaceAll(s, " ", ""))
	if err != nil {
		panic(err)
	}
	return b
}
