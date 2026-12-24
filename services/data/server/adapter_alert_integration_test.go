//go:build integration && e2e

package server

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/linxin2429/Starling/pkg/testutil"
)

// TestAdapterSchemaAlert 从已核对的登记状态开始，验证专用端点真实写入后，
// Prometheus 抓取服务注册表并按部署规则触发带安全路由标签的四类告警。
func TestAdapterSchemaAlert(t *testing.T) {
	var endpoint string
	newAdapterPair(t).checkDrift(t, func(reg *prometheus.Registry) {
		endpoint = startDriftPrometheus(t, reg)
		requireDriftKinds(t, endpoint, `(iot_data_schema_drifts == 0) unless on(kind) ALERTS{alertname="IotDataSchemaDrift"}`)
	})
	requireDriftKinds(t, endpoint, `ALERTS{alertname="IotDataSchemaDrift",alertstate="firing",service="data",team="security",severity="critical"} == 1`)
}

// 只向临时 Prometheus 转发本用例的指标端口，不连接日常环境的 Prometheus 或 Alertmanager。
func startDriftPrometheus(t *testing.T, reg *prometheus.Registry) string {
	t.Helper()
	server := httptest.NewServer(promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	t.Cleanup(server.Close)
	port := server.Listener.Addr().(*net.TCPAddr).Port
	config := fmt.Sprintf(`global:
  scrape_interval: 15s
  scrape_timeout: 10s
  evaluation_interval: 15s
rule_files: ["/etc/prometheus/data.rules.yaml"]
scrape_configs:
  - job_name: data-writer
    static_configs:
      - targets: ["%s:%d"]
`, testcontainers.HostInternal, port)
	ctx := t.Context()
	ctr, err := testcontainers.Run(ctx, testutil.PrometheusImage,
		testcontainers.WithHostPortAccess(port),
		testcontainers.WithExposedPorts("9090/tcp"),
		testcontainers.WithFiles(
			testcontainers.ContainerFile{
				ContainerFilePath: "/etc/prometheus/data.rules.yaml", FileMode: 0o644,
				HostFilePath: "../../../deploy/observability/prometheus/rules/data.rules.yaml",
			},
			testcontainers.ContainerFile{
				ContainerFilePath: "/etc/prometheus/prometheus.yml", FileMode: 0o644,
				Reader: strings.NewReader(config),
			},
		),
		testcontainers.WithWaitStrategy(wait.ForHTTP("/-/ready").WithPort("9090/tcp")))
	if ctr != nil {
		t.Cleanup(func() { assert.NoError(t, testcontainers.TerminateContainer(ctr)) })
	}
	require.NoError(t, err)
	endpoint, err := ctr.PortEndpoint(ctx, "9090/tcp", "http")
	require.NoError(t, err)
	return endpoint
}

func requireDriftKinds(t *testing.T, endpoint, query string) {
	t.Helper()
	client := http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/api/v1/query?query="+url.QueryEscape(query), http.NoBody)
		require.NoError(check, err)
		resp, err := client.Do(req)
		require.NoError(check, err)
		defer resp.Body.Close()
		require.Equal(check, http.StatusOK, resp.StatusCode)
		var reply struct {
			Status string `json:"status"`
			Data   struct {
				Result []struct {
					Metric map[string]string `json:"metric"`
				} `json:"result"`
			} `json:"data"`
		}
		require.NoError(check, json.UnmarshalRead(io.LimitReader(resp.Body, 64<<10), &reply))
		require.Equal(check, "success", reply.Status)
		kinds := make([]string, 0, len(reply.Data.Result))
		for _, sample := range reply.Data.Result {
			kinds = append(kinds, sample.Metric["kind"])
		}
		assert.ElementsMatch(check, []string{"stable", "column", "tag", "width"}, kinds)
	}, 45*time.Second, 500*time.Millisecond, "四类结构差异的查询结果不符合预期：%s", query)
}
