package northbound

import (
	"errors"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/dispatch"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/verify"
)

func TestQueryRoutes(t *testing.T) {
	g := newGateway(t)
	name := "devices/" + g.id
	ts := time.Unix(10000, 0).UTC()
	cmd := &commandv1.Command{
		Name: "commands/" + g.mid, Device: name, CreateTime: timestamppb.New(ts),
		State: commandv1.Command_STATE_SUCCEEDED, ReplyCode: 200, Revision: 4,
	}
	d := &devicev1.Device{Name: name, Connectivity: &devicev1.DeviceConnectivity{
		State: devicev1.DeviceConnectivity_STATE_ONLINE, ChangeTime: timestamppb.New(ts),
	}}
	g.routes.HandleFunc("GET /api/v1/"+name, func(w http.ResponseWriter, _ *http.Request) { g.respond(w, d) })
	g.routes.HandleFunc("GET /api/v1/devices", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		assert.Equal(t, "500", q.Get("pageSize"))
		assert.Equal(t, "next", q.Get("pageToken"))
		assert.Equal(t, `state=STATE_ONLINE AND (product_key="product1" OR product_key="product2")`, q.Get("filter"))
		g.respond(w, &devicev1.ListDevicesResponse{Devices: []*devicev1.Device{d}, TotalSize: 1})
	})
	g.routes.HandleFunc("GET /api/v1/commands", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		assert.Equal(t, "100", q.Get("pageSize"))
		assert.Contains(t, q.Get("filter"), ts.Format(time.RFC3339Nano))
		g.respond(w, &commandv1.ListCommandsResponse{Commands: []*commandv1.Command{cmd}, NextPageToken: "next"})
	})
	g.routes.HandleFunc("GET /api/v1/"+cmd.GetName(), func(w http.ResponseWriter, _ *http.Request) { g.respond(w, cmd) })
	g.routes.HandleFunc("GET /api/v1/latestProperties:batchGet", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		assert.Equal(t, "seq", q.Get("propertyIds"))
		assert.Equal(t, []string{name + "/latestProperties"}, q["names"])
		_, err := io.WriteString(w, `{"latestProperties":[{"name":"`+name+`/latestProperties","samples":[{"propertyId":"seq","value":{"intValue":"42"}}]}]}`)
		assert.NoError(t, err)
	})
	at, err := g.client.ChangeTime(t.Context(), g.tenant, g.id)
	require.NoError(t, err)
	require.Equal(t, ts.UnixMilli(), at)
	ids, n, next, err := g.client.Online(t.Context(), g.tenant, []string{"product1", "product2"}, "next", 500)
	require.NoError(t, err)
	require.Equal(t, []string{g.id}, ids)
	require.Equal(t, 1, n)
	require.Empty(t, next)
	list, next, err := g.client.Commands(t.Context(), g.tenant, verify.Span{Start: at, End: at + 10000}, "")
	require.NoError(t, err)
	require.Equal(t, "next", next)
	require.Len(t, list, 1)
	require.Equal(t, "succeeded", list[0].State)
	c, err := g.client.Command(t.Context(), g.tenant, g.mid)
	require.NoError(t, err)
	require.Equal(t, list[0], *c)
	values, err := g.client.Latest(t.Context(), g.tenant, []string{g.id})
	require.NoError(t, err)
	require.EqualValues(t, 42, values[g.id])
	c, err = g.client.Command(t.Context(), g.tenant, "missing")
	require.NoError(t, err)
	require.Nil(t, c)
}

func TestSend(t *testing.T) {
	g := newGateway(t)
	name := "devices/" + g.id
	cmd := &commandv1.Command{Name: "commands/" + g.mid, Device: name, State: commandv1.Command_STATE_SENT}
	g.routes.HandleFunc("POST /api/v1/"+name+":setProperties", func(w http.ResponseWriter, r *http.Request) {
		var req commandv1.SetDevicePropertiesRequest
		g.decode(r, &req)
		assert.InDelta(t, 9, req.GetProperties().GetFields()["v1"].GetNumberValue(), 0.01)
		g.respond(w, cmd)
	})
	g.routes.HandleFunc("POST /api/v1/"+name+":invokeService", func(w http.ResponseWriter, r *http.Request) {
		var req commandv1.InvokeDeviceServiceRequest
		g.decode(r, &req)
		if req.GetServiceId() == "slow" {
			assert.NotNil(t, req.GetTtl())
		} else {
			assert.NotNil(t, req.GetTimeout())
		}
		g.respond(w, cmd)
	})
	for _, kind := range []string{"property_set", "service_async", "service_sync"} {
		id, result := g.client.Send(t.Context(), dispatch.Request{
			Kind: kind, TenantID: g.tenant, DeviceID: g.id, Number: 509,
			TTL: time.Minute, SyncTimeout: 3 * time.Second,
		})
		require.Equal(t, g.mid, id)
		require.Equal(t, "ok", result)
	}
	_, res := g.client.Send(t.Context(), dispatch.Request{})
	require.Equal(t, "failed", res)
	for _, tc := range []struct {
		err  error
		want string
	}{
		{errors.New("failed"), "unknown"},
		{decodeStatus(429, nil), "rate_limited"},
		{decodeStatus(502, []byte("{}")), "unknown"},
		{decodeStatus(403, nil), "failed"},
		{decodeStatus(504, []byte(`{"reason":"TIMEOUT"}`)), "timeout"},
		{decodeStatus(504, []byte(`{"reason":"TIMEOUT","details":[{"domain":"apigw.iot"}]}`)), "unknown"},
	} {
		_, res = result(tc.err, "service_sync")
		require.Equal(t, tc.want, res)
	}
	data := []byte(`{"details":[{"metadata":{"command":"commands/` + g.mid + `"}}]}`)
	require.Equal(t, g.mid, decodeStatus(400, data).mid)
}
