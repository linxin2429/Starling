//go:build integration

package scheduler

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"google.golang.org/protobuf/types/known/timestamppb"

	schedulerv1 "github.com/linxin2429/Starling/api/gen/go/iot/scheduler/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/test/integration/scheduler/testutil"
)

// TestSchedulerAlerts 让真实 Prometheus 以部署配置的 15s 周期抓取和计算。只修改本测试创建的流和容器。
func TestSchedulerAlerts(t *testing.T) {
	if !suiteEnabled("scheduler-alerts") {
		t.Skip("告警触发时间回归需要 IOT_TEST_SUITE=scheduler-alerts")
	}
	f := suite.NewCluster(t, 0)
	node := f.Start(t, "a", true)
	ctx := t.Context()
	require.Eventually(t, func() bool { return f.Balanced(ctx, map[string]int{"a": 16}) }, 20*time.Second, 100*time.Millisecond)
	p := startPrometheus(t, node.AdminAddr())
	p.requireOwned(t)
	start := time.Now()
	f.RestartNATS(t, func() {
		p.requireFiring(ctx, t, "IotSchedulerShardUnowned", start)
		require.True(t, node.Ready(ctx))
	})
	p.requireOwned(t)
	checkAlertWhenFull(t, p, f, node)
}

type prometheusURL string

func startPrometheus(t *testing.T, adminAddr string) prometheusURL {
	t.Helper()
	ctx := t.Context()
	_, portText, err := net.SplitHostPort(adminAddr)
	require.NoError(t, err)
	port, err := strconv.Atoi(portText)
	require.NoError(t, err)
	config := fmt.Sprintf(`
global:
  scrape_interval: 15s
  scrape_timeout: 10s
  evaluation_interval: 15s
rule_files: ["/etc/prometheus/scheduler.rules.yaml"]
scrape_configs:
  - job_name: scheduler
    static_configs:
      - targets: ["%s:%d"]
`, testcontainers.HostInternal, port)
	ctr, err := testcontainers.Run(ctx, testutil.PrometheusImage,
		testcontainers.WithHostPortAccess(port),
		testcontainers.WithExposedPorts("9090/tcp"),
		testcontainers.WithFiles(
			testcontainers.ContainerFile{Reader: strings.NewReader(config), ContainerFilePath: "/etc/prometheus/prometheus.yml", FileMode: 0o644},
			testcontainers.ContainerFile{
				HostFilePath:      "../../../deploy/observability/prometheus/rules/scheduler.rules.yaml",
				ContainerFilePath: "/etc/prometheus/scheduler.rules.yaml", FileMode: 0o644,
			},
		),
		testcontainers.WithWaitStrategy(wait.ForHTTP("/-/ready").WithPort("9090/tcp")))
	testcontainers.CleanupContainer(t, ctr)
	require.NoError(t, err)
	addr, err := ctr.PortEndpoint(ctx, "9090/tcp", "http")
	require.NoError(t, err)
	return prometheusURL(addr)
}

func (p prometheusURL) matches(ctx context.Context, expr string) bool {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, string(p)+"/api/v1/query?query="+url.QueryEscape(expr), http.NoBody)
	if err != nil {
		return false
	}
	res, err := (&http.Client{Timeout: 2 * time.Second}).Do(request)
	if err != nil {
		return false
	}
	defer res.Body.Close()
	var reply struct {
		Status string
		Data   struct{ Result []json.RawMessage }
	}
	return res.StatusCode == http.StatusOK && json.NewDecoder(io.LimitReader(res.Body, 1<<20)).Decode(&reply) == nil &&
		reply.Status == "success" && len(reply.Data.Result) > 0
}

func (p prometheusURL) requireOwned(t *testing.T) {
	t.Helper()
	const owned = `count(max by(election) (iot_leader_is_leader{election=~"shard-[0-9]+[.]scheduler"}) == 1) == 16`
	require.Eventually(t, func() bool {
		return p.matches(t.Context(), owned)
	}, 65*time.Second, time.Second)
}

func (p prometheusURL) requireFiring(ctx context.Context, t *testing.T, alert string, start time.Time) {
	t.Helper()
	require.Eventually(t, func() bool {
		return p.matches(ctx, `ALERTS{alertname="`+alert+`",alertstate="firing"} == 1`)
	}, time.Until(start.Add(3*time.Minute)), time.Second)
	elapsed := time.Since(start)
	t.Logf("%s 从故障到触发耗时 %s", alert, elapsed)
	require.Less(t, elapsed, 3*time.Minute)
}

func checkAlertWhenFull(t *testing.T, p prometheusURL, f *testutil.Cluster, node *testutil.Node) {
	t.Helper()
	ctx := t.Context()
	stream, err := f.JS.Stream(ctx, mq.StreamTimers)
	require.NoError(t, err)
	info, err := stream.Info(ctx)
	require.NoError(t, err)
	cfg := info.Config
	cfg.MaxMsgs = 1
	_, err = f.JS.UpdateStream(ctx, cfg)
	require.NoError(t, err)
	fire := func(key string) string {
		req := &schedulerv1.ScheduleTimersRequest{Timers: []*schedulerv1.TimerSpec{{
			TenantId: idgen.NewString(), Kind: "alert", Key: key, FireTime: timestamppb.Now(),
		}}}
		got, err := node.API.ScheduleTimers(ctx, req)
		require.NoError(t, err)
		return got.GetResults()[0].GetFireId()
	}
	confirm := func(id string) {
		require.Eventually(t, func() bool {
			msg, err := stream.GetLastMsgForSubject(ctx, mq.TimerSubject("processor", "alert"))
			return err == nil && msg.Header.Get(mq.HeaderID) == id
		}, 10*time.Second, 100*time.Millisecond)
	}
	confirm(fire("first"))
	start := time.Now()
	id := fire("retry")
	p.requireFiring(ctx, t, "IotSchedulerDispatchStalled", start)
	p.requireOwned(t)
	_, err = f.JS.UpdateStream(ctx, info.Config)
	require.NoError(t, err)
	confirm(id)
}
