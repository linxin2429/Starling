package connector

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/test/load/pipeline"
)

func TestDevices(t *testing.T) {
	path := filepath.Join(t.TempDir(), "devices.jsonl")
	f := pipeline.Fixture{CredentialsPath: path, Products: []pipeline.Product{
		{Alias: "json4", ID: "a", Tenant: "load_a", ProductKey: "pkA"},
		{Alias: "json4", ID: "b", Tenant: "load_b", ProductKey: "pkB"},
	}}
	require.NoError(t, os.WriteFile(path, []byte(
		`{"product_id":"a","device_name":"first","device_secret":"fixture"}`+"\n"+
			`{"product_id":"b","device_name":"second","device_secret":"fixture"}`+"\n"), 0o600))
	ds, err := Devices(f)
	require.NoError(t, err)
	require.Equal(t, "pkA.first", ds[0].ID())
	require.Equal(t, "pkB.second", ds[1].ID())
	for _, bad := range []string{
		"", "{", `{"product_id":"x"}`,
		`{"product_id":"a","device_name":"x","device_secret":"fixture"}`,
	} {
		require.NoError(t, os.WriteFile(path, []byte(bad), 0o600))
		_, err := Devices(f)
		require.Error(t, err)
	}
}

func TestMetricTransport(t *testing.T) {
	t.Setenv("IOT_LOAD_GATEWAY", "127.0.0.1")
	t.Setenv("IOT_LOAD_CONNECTOR1_MQTT_PORT", "")
	nodes, err := Nodes()
	require.NoError(t, err)
	require.Len(t, nodes, 4)
	require.Equal(t, "127.0.0.1:1883", nodes[0].Address)
	t.Setenv("IOT_LOAD_CONNECTOR3_ADMIN_PORT", "65536")
	_, err = Nodes()
	require.Error(t, err)
	t.Setenv("IOT_LOAD_CONNECTOR2_MQTT_PORT", "123/host")
	_, err = Nodes()
	require.Error(t, err)
	_, err = NewNode("", "127.0.0.1:1883", "203.0.113.5:80")
	require.Error(t, err)
	_, err = NewNode("", "127.0.0.1:0", "127.0.0.1:80")
	require.Error(t, err)

	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/metrics" {
			http.NotFound(w, r)
			return
		}
		_, _ = fmt.Fprint(w, `# TYPE iot_connector_connection_limit gauge
iot_connector_connection_limit 50000
# TYPE iot_connector_connections gauge
iot_connector_connections 49680
# TYPE iot_connector_reconcile_sessions_total counter
iot_connector_reconcile_sessions_total{result="restored"} 8
# TYPE iot_connector_uplink_results_total counter
iot_connector_uplink_results_total{qos="0",result="committed"} 8
iot_connector_uplink_results_total{qos="1",result="committed"} 20
iot_connector_uplink_results_total{qos="1",result="rejected"} 3
# TYPE iot_leader_is_leader gauge
iot_leader_is_leader{election="reaper.connector"} 1
# TYPE iot_connector_reconcile_duration_seconds histogram
iot_connector_reconcile_duration_seconds_count{result="ok"} 9
iot_connector_reconcile_duration_seconds_count{result="skipped"} 1
iot_connector_reconcile_duration_seconds_bucket{result="ok",le="10"} 7
iot_connector_reconcile_duration_seconds_bucket{result="ok",le="+Inf"} 9
iot_connector_reconcile_duration_seconds_sum{result="ok"} 17
`)
	}))
	defer s.Close()
	n, err := NewNode("connector-load-1", nodes[0].Address, s.Listener.Addr().String())
	require.NoError(t, err)
	got, err := n.Metrics(t.Context())
	require.NoError(t, err)
	require.Equal(t, float64(49680), got.Connections)
	require.True(t, got.IsLeader)
	require.Equal(t, uint64(9), got.Rounds)
	require.Equal(t, uint64(7), got.Within10s)
	require.Equal(t, uint64(1), got.Incomplete)
	require.Equal(t, 17.0, got.ReadSeconds)
	require.Equal(t, 28.0, got.Committed)
	require.Equal(t, 3.0, got.Rejected)
	require.Equal(t, 8.0, got.Restored)
	_, err = decodeMetrics(strings.NewReader("not a metric\n"))
	require.Error(t, err)
}
