package main

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
)

type testKeys struct {
	key    string
	secret []byte
	nonces sync.Map
}

func (k *testKeys) SecretKey(_ context.Context, key string) ([]byte, error) {
	if k.key != key {
		return nil, errors.New("未知的测试应用")
	}
	return k.secret, nil
}

func (k *testKeys) Claim(_ context.Context, key string, _ time.Duration) (bool, error) {
	_, dupe := k.nonces.LoadOrStore(key, struct{}{})
	return !dupe, nil
}

func timeoutBody(domain, command string) string {
	return fmt.Sprintf(`{"reason":"TIMEOUT","details":[{"reason":"TIMEOUT","domain":%q,"metadata":{"command":%q}}]}`, domain, command)
}

func successBody(id, method string, i int) string {
	name := "commands/" + idgen.NewString()
	mode, typ := "MODE_ASYNC", "TYPE_SERVICE_INVOKE"
	switch method {
	case "thing.service.echo":
		mode = "MODE_SYNC"
	case "thing.property.set":
		typ = "TYPE_PROPERTY_SET"
	}
	return fmt.Sprintf(`{"name":%q,"device":%q,"state":"STATE_SUCCEEDED","mode":%q,"type":%q,"method":%q,
                         "replyCode":200,"output":{"n":%d}}`, name, "devices/"+id, mode, typ, method, i)
}

func mockGateway(t *testing.T, clk clock.Clock, id string) sender {
	t.Helper()
	keys := &testKeys{key: idgen.Compact(idgen.New()), secret: []byte(idgen.Compact(idgen.New()))}
	signer, err := authn.NewAKSKSigner(keys.key, keys.secret, clk)
	require.NoError(t, err)
	verifier, err := authn.NewAKSKVerifier(authn.DefaultAKSKConfig(), keys, keys, clk)
	require.NoError(t, err)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		k, err := verifier.Verify(r.Context(), r)
		assert.NoError(t, err)
		assert.Equal(t, keys.key, k)
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "application/json", r.Header.Get("Content-Type"))
		body, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		switch r.URL.Path {
		case "/api/v1/devices/" + id + ":setProperties":
			var req commandv1.SetDevicePropertiesRequest
			assert.NoError(t, protojson.Unmarshal(body, &req))
			assert.InDelta(t, 17, req.GetProperties().GetFields()["v1"].GetNumberValue(), .001)
			io.WriteString(w, successBody(id, "thing.property.set", 17))
		case "/api/v1/devices/" + id + ":invokeService":
			var req commandv1.InvokeDeviceServiceRequest
			assert.NoError(t, protojson.Unmarshal(body, &req))
			if req.GetServiceId() == "count" {
				assert.Equal(t, 30*time.Second, req.GetTimeout().AsDuration())
				assert.Empty(t, req.GetParams().GetFields())
				w.WriteHeader(http.StatusGatewayTimeout)
				io.WriteString(w, timeoutBody("command.iot", "commands/"+idgen.NewString()))
				return
			}
			assert.Nil(t, req.GetTimeout())
			i := int(req.GetParams().GetFields()["n"].GetNumberValue())
			io.WriteString(w, successBody(id, "thing.service."+req.GetServiceId(), i))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)
	client, err := httpClient(clk, "127.0.0.1")
	require.NoError(t, err)
	t.Cleanup(client.HTTPClient().CloseIdleConnections)
	return sender{base: server.URL, client: client, signer: signer, clk: clk}
}

func TestSignedRequests(t *testing.T) {
	id := idgen.NewString()
	clk := clock.NewFake(time.Unix(1740801600, 0))
	s := mockGateway(t, clk, id)
	for _, method := range []string{"set", "echo", "slow", "count"} {
		require.Empty(t, s.send(t.Context(), id, method, 17), method)
	}
	require.Equal(t, "http_404", s.send(t.Context(), idgen.NewString(), "echo", 17))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.Equal(t, "transport", s.send(ctx, id, "echo", 17))
	s.base = "invalid://["
	require.Equal(t, "request", s.send(t.Context(), id, "echo", 17))
}

func TestShardScheduling(t *testing.T) {
	id := idgen.NewString()
	clk := clock.NewFake(time.Unix(1740801600, 0))
	sender := mockGateway(t, clk, id)
	phase := stage{Name: "sync", Rate: clients, Duration: time.Second, Start: clk.Now()}
	w := assignment{Devices: []string{id}}
	result, err := sender.stage(t.Context(), phase, w)
	require.NoError(t, err)
	require.Equal(t, []outcome{{Method: "echo"}}, result)
	clk.Advance(101 * time.Millisecond)
	result, err = sender.stage(t.Context(), phase, w)
	require.NoError(t, err)
	require.Equal(t, []outcome{{Problem: "late"}}, result)
	w.Index = 1
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = sender.stage(ctx, phase, w)
	require.ErrorIs(t, err, context.Canceled)
}

func TestClassify(t *testing.T) {
	id := idgen.NewString()
	command := "commands/" + idgen.NewString()
	echo := successBody(id, "thing.service.echo", 0)
	slow := successBody(id, "thing.service.slow", 0)
	for _, tt := range []struct {
		name                  string
		status                int
		method, body, problem string
	}{
		{"命令超时", 504, "count", timeoutBody("command.iot", command), ""},
		{"网关超时", 504, "count", timeoutBody("apigw.iot", command), "gateway_timeout"},
		{"来源缺失", 504, "count", timeoutBody("", command), "gateway_timeout"},
		{"名称错误", 504, "count", timeoutBody("command.iot", "commands/missing"), "gateway_timeout"},
		{"意外成功", 200, "count", echo, "expected_timeout"},
		{"设备错误", 200, "echo", successBody(idgen.NewString(), "thing.service.echo", 0), "invalid_response"},
		{"方法错误", 200, "echo", slow, "wrong_method"},
		{"缺失应答", 200, "echo", strings.Replace(echo, `"n":0`, `"n":null`, 1), "wrong_reply"},
		{"错误应答", 200, "echo", successBody(id, "thing.service.echo", 2), "wrong_reply"},
		{"属性写入失败", 200, "set", strings.Replace(successBody(id, "thing.property.set", 0), "STATE_SUCCEEDED", "STATE_FAILED", 1), "failed"},
		{"意外同步", 200, "slow", strings.Replace(slow, "MODE_ASYNC", "MODE_SYNC", 1), "failed"},
		{"服务拒绝", 429, "set", "{}", "http_429"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.problem, classify(tt.status, []byte(tt.body), id, tt.method, 0))
		})
	}
}

func TestWorkerBoundary(t *testing.T) {
	private := netip.MustParseAddr("172.30.1.15")
	addr, err := gatewayAddress([]netip.Addr{private})
	require.NoError(t, err)
	require.Equal(t, private.String(), addr)
	_, err = gatewayAddress(nil)
	require.Error(t, err)
	_, err = gatewayAddress([]netip.Addr{private, netip.MustParseAddr("127.0.0.1")})
	require.Error(t, err)
	w := assignment{StartMS: 1, Devices: make([]string, perClient), Secret: []byte(idgen.NewString())}
	bad, err := json.Marshal(w)
	require.NoError(t, err)
	for i := range w.Devices {
		w.Devices[i] = idgen.NewString()
	}
	noKey, err := json.Marshal(w)
	require.NoError(t, err)
	for _, input := range [][]byte{nil, []byte("{}"), bad, noKey} {
		err = worker(t.Context(), clock.Real(), bytes.NewReader(input), io.Discard)
		require.Error(t, err)
		require.NotContains(t, err.Error(), string(w.Secret))
	}
	require.Equal(t, "[REDACTED] [REDACTED]", fmt.Sprintf("%v %#v", w, w))
}
