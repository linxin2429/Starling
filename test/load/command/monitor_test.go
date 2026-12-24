package main

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
)

func TestLocalPorts(t *testing.T) {
	const key = "IOT_COMMAND_TEST_PORT"
	for _, malformed := range []string{"65536", "0", "-1", "host:80", "5432?name=port"} {
		t.Setenv(key, malformed)
		_, err := localAddress(key, "1234")
		require.Error(t, err)
	}
	for value, want := range map[string]string{"": "127.0.0.1:1234", "65535": "127.0.0.1:65535"} {
		t.Setenv(key, value)
		addr, err := localAddress(key, "1234")
		require.NoError(t, err)
		require.Equal(t, want, addr)
	}
	t.Setenv("IOT_NATS_PORT", "-1")
	_, _, err := openBus()
	require.Error(t, err)
	t.Setenv("IOT_PG_PORT", "-1")
	_, err = openPG(t.Context())
	require.Error(t, err)
	t.Setenv("IOT_PROMETHEUS_PORT", "-1")
	_, err = dlqIncrease(t.Context(), clock.Real(), time.Time{})
	require.Error(t, err)
}

func TestPrometheusDLQ(t *testing.T) {
	clk := clock.NewFake(time.Unix(1740801600, 0))
	for _, tt := range []struct {
		name  string
		code  int
		body  string
		value float64
		fail  bool
	}{
		{"没有死信", 200, `{"status":"success","data":{"result":[{"value":[1,"0"]}]}}`, 0, false},
		{"已有死信", 200, `{"status":"success","data":{"result":[{"value":[1,"1.25"]}]}}`, 1.25, false},
		{"指标缺失", 200, `{"status":"success","data":{"result":[]}}`, 0, true},
		{"格式错误", 200, `{"status":"success","data":{"result":[{"value":[1]}]}}`, 0, true},
		{"非数", 200, `{"status":"success","data":{"result":[{"value":[1,"NaN"]}]}}`, 0, true},
		{"无效数", 200, `{"status":"success","data":{"result":[{"value":[1,"-1"]}]}}`, 0, true},
		{"查询失败", 503, "", 0, true},
		{"错误标签", 200, `{"status":"error"}`, 0, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, "/api/v1/query", r.URL.Path)
				assert.Equal(t, `sum(increase(iot_mq_dlq_messages_total{consumer="iam-audit"}[150s]))`, r.URL.Query().Get("query"))
				w.WriteHeader(tt.code)
				io.WriteString(w, tt.body)
			}))
			t.Cleanup(srv.Close)
			_, port, err := net.SplitHostPort(srv.Listener.Addr().String())
			require.NoError(t, err)
			t.Setenv("IOT_PROMETHEUS_PORT", port)
			n, err := dlqIncrease(t.Context(), clk, clk.Now().Add(-2*time.Minute))
			if tt.fail {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.InDelta(t, tt.value, n, .01)
		})
	}
}

func TestQueues(t *testing.T) {
	end := time.UnixMilli(200000)
	backlog := sample{MS: 199000, Status: [8]uint64{1, 2, 3, 4, 5, 6, 7, 8}, Audit: 11, Fill: .5}
	drained := sample{MS: 500000}
	limits, err := auditQueues([]sample{backlog, drained}, end, 0)
	require.NoError(t, err)
	require.Equal(t, queues{MaxStatus: 36, MaxAudit: 11, MaxFraction: .5, AuditDrainMS: 300000}, limits)
	for _, tt := range []struct {
		name string
		data []sample
		dlq  float64
	}{
		{"采样不足", nil, 0},
		{"重现积压", []sample{{MS: 200000}, {MS: 500000, Audit: 1}}, 0},
		{"未及时清空", []sample{backlog, {MS: 500001}}, 0},
		{"容量超限", []sample{{MS: 200000, Fill: .5000001}}, 0},
		{"进入死信", []sample{backlog, drained}, .1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			_, err := auditQueues(tt.data, end, tt.dlq)
			require.Error(t, err)
		})
	}
}

func TestPostgresCounters(t *testing.T) {
	prev := counters{10, 11, 12, 13, time.Unix(1740801600, 0)}
	after := counters{810, 211, 612, 1013, prev.at.Add(2 * time.Second)}
	got, err := after.rate("steady", prev)
	require.NoError(t, err)
	require.Equal(t, throughput{Phase: "steady", Commits: 400, Inserted: 100, Updated: 300, Outbox: 500}, got)
	_, err = prev.rate("steady", prev)
	require.Error(t, err)
	after.updated = 0
	_, err = after.rate("steady", prev)
	require.Error(t, err)
	before := size{rows: 17, bytes: 2048}
	volume, err := size{rows: 117, bytes: 152048}.growth(before)
	require.NoError(t, err)
	require.Equal(t, auditVolume{
		Records: 100, Bytes: 150000, Average: 1500, Ratio: 1,
		Daily: 1296000000, Annual: 473040000000,
		CombinedDaily: 1944000000, CombinedAnnual: 709560000000,
	}, volume)
	for _, v := range []size{{rows: 20, bytes: 2048}, {rows: 17, bytes: 4096}, {rows: 12, bytes: 1024}} {
		_, err = v.growth(before)
		require.Error(t, err)
	}
}
