package lwm2m

import (
	"math"
	"testing"
	"time"

	"github.com/fxamacker/cbor/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// leshanSenMLJSON 摘自 Leshan demo client 对 /3442/0 的实际响应（技术验证时抓取）。
const leshanSenMLJSON = `[{"bn":"/3442/0/","n":"160","v":946684800},{"n":"1120/0","v":1024},` +
	`{"n":"130","v":3.14159},{"n":"1125/0","v":9223372036854775808},{"n":"170","vs":"3:0"},` +
	`{"n":"140","vb":true},{"n":"110","vs":"initial value"},{"n":"150","vd":"ASNFZ4mrze8"},` +
	`{"n":"171","vlo":"1:2"}]`

func TestDecodeSenMLJSONLeshan(t *testing.T) {
	recs, err := DecodeSenMLJSON([]byte(leshanSenMLJSON))
	require.NoError(t, err)
	got := map[string]Value{}
	for _, r := range recs {
		got[r.Path.String()] = r.Value
	}
	assert.Equal(t, IntValue(946684800), got["/3442/0/160"])
	assert.Equal(t, IntValue(1024), got["/3442/0/1120/0"])
	assert.Equal(t, FloatValue(3.14159), got["/3442/0/130"])
	assert.Equal(t, Value{Kind: KindUnsigned, Uint: 1 << 63}, got["/3442/0/1125/0"])
	assert.Equal(t, StringValue("3:0"), got["/3442/0/170"])
	assert.Equal(t, BoolValue(true), got["/3442/0/140"])
	assert.Equal(t, StringValue("initial value"), got["/3442/0/110"])
	assert.Equal(t, OpaqueValue([]byte{0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef}), got["/3442/0/150"])
	assert.Equal(t, ObjlnkValue(1, 2), got["/3442/0/171"])
}

func typedRecords() []Record {
	return []Record{
		{MustPath(3442, 0, 110), StringValue("中文 value")},
		{MustPath(3442, 0, 120), IntValue(-42)},
		{MustPath(3442, 0, 125), Value{Kind: KindUnsigned, Uint: math.MaxUint64}},
		{MustPath(3442, 0, 126), Value{Kind: KindUnsigned, Uint: 5}},
		{MustPath(3442, 0, 130), FloatValue(-2.5)},
		{MustPath(3442, 0, 140), BoolValue(false)},
		{MustPath(3442, 0, 150), OpaqueValue([]byte{0xde, 0xad})},
		{MustPath(3442, 0, 151), OpaqueValue(nil)},
		{MustPath(3442, 0, 152), Value{Kind: KindRaw, Bytes: []byte{1}}},
		{MustPath(3442, 0, 160), TimeValue(time.Unix(1700000000, 0))},
		{MustPath(3442, 0, 170), ObjlnkValue(3, 0)},
		{MustPath(3442, 0, 1120, 0), IntValue(1 << 40)},
	}
}

// normalized 返回解码后应得到的值：opaque / raw 统一为 opaque，时间为整数，int64 范围内的无符号数为整数（SenML 无法区分）。
func normalized(v Value) Value {
	switch v.Kind {
	case KindRaw, KindOpaque:
		b := v.Bytes
		if b == nil {
			b = []byte{}
		}
		return Value{Kind: KindOpaque, Bytes: b}
	case KindTime:
		return IntValue(v.Time.Unix())
	case KindUnsigned:
		if v.Uint <= math.MaxInt64 {
			return IntValue(int64(v.Uint))
		}
	default:
	}
	return v
}

func TestSenMLRoundTrip(t *testing.T) {
	codecs := []struct {
		name string
		enc  func([]Record) ([]byte, error)
		dec  func([]byte) ([]Record, error)
	}{
		{"json", EncodeSenMLJSON, DecodeSenMLJSON},
		{"cbor", EncodeSenMLCBOR, DecodeSenMLCBOR},
	}
	for _, c := range codecs {
		t.Run(c.name, func(t *testing.T) {
			recs := typedRecords()
			b, err := c.enc(recs)
			require.NoError(t, err)
			got, err := c.dec(b)
			require.NoError(t, err)
			require.Len(t, got, len(recs))
			for i, want := range recs {
				assert.Equal(t, want.Path, got[i].Path)
				w := normalized(want.Value)
				if w.Kind == KindOpaque {
					assert.Equal(t, w.Bytes, got[i].Value.AsBytes(), want.Path.String())
					continue
				}
				assert.Equal(t, w, got[i].Value, want.Path.String())
			}
		})
	}
}

func TestDecodeSenMLCBORBaseName(t *testing.T) {
	bn, n1, n2 := "/3/0/", "0", "9"
	data, err := cbor.Marshal([]senmlCBORRecord{
		{BaseName: &bn, Name: &n1, StringValue: strPtr("Leshan")},
		{Name: &n2, Value: float32(80.5)},
		{Name: strPtr("13"), Value: int64(-1)},
	})
	require.NoError(t, err)
	recs, err := DecodeSenMLCBOR(data)
	require.NoError(t, err)
	require.Len(t, recs, 3)
	assert.Equal(t, MustPath(3, 0, 0), recs[0].Path)
	assert.Equal(t, "Leshan", recs[0].Value.AsString())
	assert.Equal(t, FloatValue(80.5), recs[1].Value)
	assert.Equal(t, IntValue(-1), recs[2].Value)
}

func strPtr(s string) *string { return &s }

func TestSenMLErrors(t *testing.T) {
	jsonCases := map[string]string{
		"not-json":       `{`,
		"not-path":       `[{"n":"temp","v":1}]`,
		"object-level":   `[{"n":"/3/0","v":1}]`,
		"no-value":       `[{"n":"/3/0/1"}]`,
		"two-values":     `[{"n":"/3/0/1","v":1,"vs":"a"}]`,
		"bad-base64":     `[{"n":"/3/0/1","vd":"%%%"}]`,
		"bad-objlnk":     `[{"n":"/3/0/1","vlo":"3"}]`,
		"bad-objlnk-num": `[{"n":"/3/0/1","vlo":"a:b"}]`,
		"bad-number":     `[{"n":"/3/0/1","v":1e999}]`,
	}
	for name, in := range jsonCases {
		t.Run("json-"+name, func(t *testing.T) {
			_, err := DecodeSenMLJSON([]byte(in))
			require.Error(t, err)
		})
	}
	badV, err := cbor.Marshal([]map[int]any{{0: "/3/0/1", 2: "x"}})
	require.NoError(t, err)
	badObjlnk, err := cbor.Marshal([]map[any]any{{0: "/3/0/1", "vlo": "x"}})
	require.NoError(t, err)
	for name, in := range map[string][]byte{"not-cbor": {0xff}, "bad-v": badV, "bad-vlo": badObjlnk} {
		t.Run("cbor-"+name, func(t *testing.T) {
			_, err := DecodeSenMLCBOR(in)
			require.Error(t, err)
		})
	}
	_, err = EncodeSenMLJSON([]Record{{MustPath(3, 0, 1), FloatValue(math.Inf(1))}})
	require.Error(t, err)
}

func TestDecodeBase64Variants(t *testing.T) {
	for _, s := range []string{"3q0", "3q0=", "3q0"} {
		b, err := decodeBase64(s)
		require.NoError(t, err)
		assert.Equal(t, []byte{0xde, 0xad}, b)
	}
	b, err := decodeBase64("+/8=")
	require.NoError(t, err)
	assert.Equal(t, []byte{0xfb, 0xff}, b)
}

// FuzzDecodeSenMLJSON 验证任意输入不会 panic，且解码成功的记录可以重新编码。
func FuzzDecodeSenMLJSON(f *testing.F) {
	f.Add([]byte(leshanSenMLJSON))
	f.Add([]byte(`[{"bn":"/3/0/","n":"0","vs":"x"}]`))
	f.Add([]byte(`[]`))
	f.Fuzz(func(t *testing.T, data []byte) {
		recs, err := DecodeSenMLJSON(data)
		if err != nil {
			return
		}
		_, err = EncodeSenMLJSON(recs)
		require.NoError(t, err)
	})
}

// FuzzDecodeSenMLCBOR 验证任意输入不会 panic，且解码成功的记录往返一致。
func FuzzDecodeSenMLCBOR(f *testing.F) {
	seed, err := EncodeSenMLCBOR(typedRecords())
	if err != nil {
		f.Fatal(err)
	}
	f.Add(seed)
	f.Add([]byte{0x80})
	f.Fuzz(func(t *testing.T, data []byte) {
		recs, err := DecodeSenMLCBOR(data)
		if err != nil {
			return
		}
		enc, err := EncodeSenMLCBOR(recs)
		require.NoError(t, err)
		again, err := DecodeSenMLCBOR(enc)
		require.NoError(t, err)
		require.Len(t, again, len(recs))
	})
}
