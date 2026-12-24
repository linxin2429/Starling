package push

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPorts(t *testing.T) {
	for _, name := range []string{
		"IOT_LOAD_PUSH_HTTP_PORT", "IOT_LOAD_PUSH_ADMIN_PORT",
		"IOT_LOAD_TOXIPROXY_PORT", "IOT_LOAD_TOXIPROXY_PROXY_PORT",
	} {
		t.Setenv(name, "")
	}
	p, err := LoadPorts()
	require.NoError(t, err)
	require.Equal(t, Ports{HTTP: 18083, Admin: 19096, Control: 18474, Proxy: 18475}, p)
	t.Setenv("IOT_LOAD_TOXIPROXY_PORT", "24485")
	p, err = LoadPorts()
	require.NoError(t, err)
	require.Equal(t, 24486, p.Proxy)
	t.Setenv("IOT_LOAD_PUSH_HTTP_PORT", "24479")
	t.Setenv("IOT_LOAD_PUSH_ADMIN_PORT", "24482")
	t.Setenv("IOT_LOAD_TOXIPROXY_PROXY_PORT", "24490")
	p, err = LoadPorts()
	require.NoError(t, err)
	require.Equal(t, "127.0.0.1:24481", p.HTTPAddr(2))
	require.Equal(t, "127.0.0.1:24490", p.ProxyAddr())
	for _, v := range []string{"24482", "24484", "24489", "65534", "65536", "0", "01", "-1", "x:22", "1+1"} {
		t.Setenv("IOT_LOAD_PUSH_HTTP_PORT", v)
		_, err := LoadPorts()
		require.Error(t, err, v)
	}
}
