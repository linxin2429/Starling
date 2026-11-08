package cli_test

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/app/cli"
)

// newProbeTarget 返回模拟管理端口的测试服务器：/readyz 为 200，/down 为 503，
// /redirect 重定向到 /readyz，/hang 阻塞到客户端断开。
func newProbeTarget(t *testing.T) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(`{"status":"UP"}`)) })
	mux.HandleFunc("/down", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) })
	mux.HandleFunc("/redirect", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/readyz", http.StatusFound)
	})
	mux.HandleFunc("/hang", func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() })
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func TestProbeCommand(t *testing.T) {
	t.Parallel()
	srv := newProbeTarget(t)
	closed := httptest.NewServer(http.NotFoundHandler())
	closed.Close()
	tests := []struct {
		name     string
		probeURL string // Spec.ProbeURL
		args     []string
		wantCode int
	}{
		{"就绪", "", []string{"probe", "--url", srv.URL + "/readyz"}, 0},
		{"Spec.ProbeURL 作为默认地址", srv.URL + "/readyz", []string{"probe"}, 0},
		{"--url 优先于 Spec.ProbeURL", srv.URL + "/readyz", []string{"probe", "--url", srv.URL + "/down"}, 1},
		{"非 2xx", "", []string{"probe", "--url", srv.URL + "/down"}, 1},
		{"重定向视为未就绪", "", []string{"probe", "--url", srv.URL + "/redirect"}, 1},
		{"连接失败", "", []string{"probe", "--url", closed.URL + "/readyz"}, 1},
		{"地址非法", "", []string{"probe", "--url", "http://[::1"}, 1},
		{"超时", "", []string{"probe", "--url", srv.URL + "/hang", "--timeout", "50ms"}, 1},
		{"超时非法", "", []string{"probe", "--url", srv.URL + "/readyz", "--timeout", "0s"}, 1},
		{"不接受位置参数", "", []string{"probe", srv.URL + "/readyz"}, 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			var out bytes.Buffer
			spec := cli.Spec{Name: "demo", Out: &out, ProbeURL: tt.probeURL}
			assert.Equal(t, tt.wantCode, cli.ExecuteArgs(context.Background(), spec, tt.args))
		})
	}
}

func TestProbeCommandDefaults(t *testing.T) {
	t.Parallel()
	root := cli.NewRootCommand(cli.Spec{Name: "demo", Out: &bytes.Buffer{}})
	probe, _, err := root.Find([]string{"probe"})
	require.NoError(t, err)
	require.Equal(t, "probe", probe.Name(), "根命令内置 probe 子命令")
	assert.Equal(t, cli.DefaultProbeURL, probe.Flags().Lookup("url").DefValue)
	assert.Equal(t, cli.DefaultProbeTimeout.String(), probe.Flags().Lookup("timeout").DefValue)

	custom := cli.ProbeCommand("http://127.0.0.1:19090/readyz")
	assert.Equal(t, "http://127.0.0.1:19090/readyz", custom.Flags().Lookup("url").DefValue)
}

func TestProbe(t *testing.T) {
	t.Parallel()
	srv := newProbeTarget(t)
	require.NoError(t, cli.Probe(context.Background(), srv.URL+"/readyz", time.Second))
	err := cli.Probe(context.Background(), srv.URL+"/down", time.Second)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "503")

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, cli.Probe(canceled, srv.URL+"/readyz", time.Second), context.Canceled)
}
