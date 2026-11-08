package lwm2m

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
)

func TestContentFormatString(t *testing.T) {
	tests := map[ContentFormat]string{
		FormatText: "text", FormatLinkFormat: "link-format", FormatOpaque: "opaque", FormatCBOR: "cbor",
		FormatSenMLJSON: "senml+json", FormatSenMLCBOR: "senml+cbor", FormatTLV: "tlv",
		FormatLwM2MJSON: "lwm2m+json", FormatLwM2MCBOR: "lwm2m+cbor", ContentFormat(9): "ct(9)",
	}
	for f, want := range tests {
		assert.Equal(t, want, f.String())
	}
}

func TestEncodeDecodeDispatch(t *testing.T) {
	p := MustPath(3, 0, 14)
	recs := []Record{{Path: p, Value: StringValue("+08:00")}}
	for _, f := range []ContentFormat{FormatText, FormatOpaque, FormatTLV, FormatSenMLJSON, FormatSenMLCBOR} {
		t.Run(f.String(), func(t *testing.T) {
			b, err := Encode(f, p, recs)
			require.NoError(t, err)
			got, err := Decode(f, p, b)
			require.NoError(t, err)
			require.Len(t, got, 1)
			assert.Equal(t, p, got[0].Path)
			assert.Equal(t, "+08:00", got[0].Value.AsString())
		})
	}
}

func TestEncodeDecodeErrors(t *testing.T) {
	p := MustPath(3, 0, 14)
	_, err := Decode(FormatText, MustPath(3, 0), []byte("x"))
	require.Error(t, err)
	_, err = Decode(FormatText, p, []byte{0xff, 0xfe})
	require.Error(t, err)
	_, err = Decode(FormatOpaque, MustPath(3), []byte("x"))
	require.Error(t, err)
	_, err = Decode(FormatLwM2MJSON, p, []byte("{}"))
	assert.True(t, errorx.IsCode(err, errorx.CodeUnimplemented))
	_, err = Encode(FormatLwM2MCBOR, p, nil)
	assert.True(t, errorx.IsCode(err, errorx.CodeUnimplemented))
	_, err = Encode(FormatText, p, []Record{{Path: MustPath(3, 0, 15), Value: StringValue("x")}})
	require.Error(t, err)
	_, err = Encode(FormatText, MustPath(3, 0), []Record{{Path: MustPath(3, 0), Value: StringValue("x")}})
	require.Error(t, err)
}

func TestParseLinkFormat(t *testing.T) {
	// Leshan demo client 的实际注册负载（技术验证时抓取）。
	payload := `</>;rt="oma.lwm2m";ct=11543,</1/0>,</3>;ver=1.2,</3/0>,</6/0>,</3303>;ver=1.1,</3303/0>,` +
		`</3442/0>,</x>;title="a,b;c",<3/9>`
	links, err := ParseLinkFormat(payload)
	require.NoError(t, err)
	require.Len(t, links, 10)
	assert.Equal(t, Link{Target: "/", Params: map[string]string{"rt": "oma.lwm2m", "ct": "11543"}}, links[0])
	assert.Equal(t, "1.2", links[2].Params["ver"])
	assert.Equal(t, "a,b;c", links[8].Params["title"])

	paths := ObjectLinks(links)
	want := []Path{MustPath(1, 0), MustPath(3), MustPath(3, 0), MustPath(6, 0), MustPath(3303), MustPath(3303, 0), MustPath(3442, 0)}
	assert.Equal(t, want, paths)

	links, err = ParseLinkFormat(`</3/0/1>;dim=2;obs, ,</3/0/2>`)
	require.NoError(t, err)
	require.Len(t, links, 2)
	assert.Equal(t, map[string]string{"dim": "2", "obs": ""}, links[0].Params)

	for _, bad := range []string{`/3/0`, `</3/0`} {
		_, err := ParseLinkFormat(bad)
		require.Error(t, err, bad)
	}
}

// FuzzParseLinkFormat 验证任意输入不会 panic，解析出的对象路径都合法。
func FuzzParseLinkFormat(f *testing.F) {
	f.Add(`</>;rt="oma.lwm2m";ct=11543,</1/0>,</3>;ver=1.2,</3/0>`)
	f.Add(`</x>;title="a,b"`)
	f.Add(`<`)
	f.Fuzz(func(t *testing.T, s string) {
		links, err := ParseLinkFormat(s)
		if err != nil {
			return
		}
		for _, p := range ObjectLinks(links) {
			require.True(t, p.Depth() == 1 || p.Depth() == 2)
		}
	})
}
