package engine

import (
	"encoding/base64"
	"strings"
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/services/connector/internal/biz"
)

func TestProperties(t *testing.T) {
	p := &packets.Properties{
		ResponseTopic: "/r", ContentType: "text/plain", CorrelationData: []byte{1, 2, 3},
		User: []packets.UserProperty{
			{Key: "Case+Key", Val: "first"},
			{Key: "caSE_key", Val: "lost"},
			{Key: "", Val: "empty"},
			{Key: "汉字.", Val: "cn"},
		},
	}
	props, ok := uplinkProperties(p)
	require.True(t, ok)
	require.Equal(t, map[string]string{
		"mqtt.response_topic": "/r", "mqtt.content_type": "text/plain", "mqtt.correlation_data": "AQID",
		"mqtt.user.case_key": "first", "mqtt.user.": "empty", "mqtt.user.__.": "cn",
	}, props)
	p.User = make([]packets.UserProperty, 17)
	_, ok = uplinkProperties(p)
	require.False(t, ok)
	p.User = []packets.UserProperty{{Val: strings.Repeat("x", 4096)}}
	_, ok = uplinkProperties(p)
	require.True(t, ok)
	p.User[0].Key = "a"
	_, ok = uplinkProperties(p)
	require.False(t, ok)
}

func FuzzPropertyKey(f *testing.F) {
	for _, s := range []string{"", "HELLO", "用户名.", "k\x00", strings.Repeat("x", 55)} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, k string) {
		v := propertyKey(k)
		if len(v) > 64 || !strings.HasPrefix(v, propertyPrefix) {
			t.Fatalf("非法属性键 %q", v)
		}
		for _, r := range v {
			if (r < 'a' || r > 'z') && (r < '0' || r > '9') && r != '.' && r != '_' {
				t.Fatalf("非法属性字符 %q", v)
			}
		}
	})
}

func FuzzPropertiesRoundTrip(f *testing.F) {
	f.Add("A+", "hello", []byte{0, 255})
	f.Add("", "", []byte{})
	f.Add(strings.Repeat("中", 57), "value", []byte("correlation"))
	f.Fuzz(func(t *testing.T, key, value string, correlation []byte) {
		in := packets.Properties{
			ContentType: "application/json", ResponseTopic: "/response", CorrelationData: correlation,
			User: []packets.UserProperty{{Key: key, Val: value}, {Key: key, Val: "other"}},
		}
		m, ok := uplinkProperties(&in)
		if 2*len(key)+len(value)+len("other") > 4096 {
			require.False(t, ok)
			return
		}
		require.True(t, ok)
		raw, err := base64.StdEncoding.DecodeString(m["mqtt.correlation_data"])
		require.NoError(t, err)
		out := properties(&biz.Outbound{Properties: m, Correlation: raw}, time.Unix(1700000000, 0))
		require.Equal(t, in.ContentType, out.ContentType)
		require.Equal(t, in.ResponseTopic, out.ResponseTopic)
		require.Equal(t, string(correlation), string(out.CorrelationData))
		require.Len(t, out.User, 1)
		require.Equal(t, strings.TrimPrefix(propertyKey(key), propertyPrefix), out.User[0].Key)
		require.Equal(t, value, out.User[0].Val)
	})
}
