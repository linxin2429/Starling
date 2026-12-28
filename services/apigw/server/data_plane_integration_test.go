//go:build integration

package server

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/emptypb"

	commandv1 "github.com/linxin2429/Starling/api/gen/go/iot/command/v1"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/apigw/conf"
)

// planeBackend 每个后端独占一个监听，可单独停服。网关使用真实生成的转码器与 gRPC 连接。
type planeBackend struct {
	recorder
	listener    *bufconn.Listener
	server      *grpc.Server
	deny        atomic.Bool
	beforeReply func(context.Context) error
}

func newPlaneBackend(t *testing.T, beforeReply func(context.Context) error) *planeBackend {
	t.Helper()
	b := &planeBackend{listener: bufconn.Listen(1 << 20), beforeReply: beforeReply}
	b.server = grpc.NewServer(grpc.UnknownServiceHandler(b.serve))
	go func() { _ = b.server.Serve(b.listener) }()
	t.Cleanup(b.server.Stop)
	return b
}

func (b *planeBackend) serve(_ any, stream grpc.ServerStream) error {
	if err := stream.RecvMsg(&emptypb.Empty{}); err != nil {
		return err
	}
	method, _ := grpc.MethodFromServerStream(stream)
	b.record(stream.Context(), method)
	if b.deny.Load() {
		return status.Error(codes.PermissionDenied, "权限不足")
	}
	if b.beforeReply != nil {
		if err := b.beforeReply(stream.Context()); err != nil {
			return err
		}
	}
	if strings.HasPrefix(method, "/iot.command.v1.CommandService/") {
		return stream.SendMsg(&commandv1.Command{Name: "commands/" + sampleID})
	}
	return stream.SendMsg(&emptypb.Empty{})
}

func TestDataPlaneBackends(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ backend, service, get, post, read, write string }{
		{
			"connector", "DeviceSessionService", "deviceSessions/" + sampleID, "deviceSessions/" + sampleID + ":disconnect",
			"GetDeviceSession", "DisconnectDeviceSession",
		},
		{
			"processor", "ProcessorScriptCircuitService", "products/" + sampleID + "/processorScriptCircuit",
			"products/" + sampleID + "/processorScriptCircuit:open", "GetProcessorScriptCircuit", "OpenProcessorScriptCircuit",
		},
		{
			"data", "DlqMessageService", "dlqMessages/" + sampleID, "dlqMessages/" + sampleID + ":replay",
			"GetDlqMessage", "ReplayDlqMessage",
		},
		{"command", "CommandService", "commands/" + sampleID, "commands/" + sampleID + ":cancel", "GetCommand", "CancelCommand"},
		{
			"data", "DataExportTaskService", "dataExportTasks/" + sampleID, "dataExportTasks/" + sampleID + ":cancel",
			"GetDataExportTask", "CancelDataExportTask",
		},
		{"rule", "RuleService", "rules/" + sampleID, "rules", "GetRule", "CreateRule"},
		{
			"alarm", "AlarmService", "alarms/" + sampleID, "alarms/" + sampleID + ":acknowledge",
			"GetAlarm", "AcknowledgeAlarm",
		},
		{
			"notify", "InboxService", "inboxMessages/" + sampleID, "inboxMessages/" + sampleID + ":markRead",
			"GetInboxMessage", "MarkInboxMessageRead",
		},
		{
			"product", "ScriptService", "products/" + sampleID + "/scriptDraft", "products/" + sampleID + "/scriptDraft:run",
			"GetScriptDraft", "RunScriptDraft",
		},
	} {
		t.Run(tc.backend, func(t *testing.T) {
			b := newPlaneBackend(t, nil)
			e := startEnv(t, envOptions{listeners: map[string]*bufconn.Listener{tc.backend: b.listener}})
			role := "tenant_admin"
			if tc.backend == "processor" || tc.backend == "data" {
				role = "platform_super_admin"
			}
			tok, _, err := e.users.Issue(authn.UserClaims{
				Subject: idgen.NewString(), TenantID: idgen.NewString(),
				SessionID: idgen.NewString(), Roles: []string{role},
			})
			require.NoError(t, err)
			h := map[string]string{"Authorization": "Bearer " + tok}
			for _, op := range []struct{ method, path, body, rpc string }{
				{http.MethodGet, tc.get, "", tc.read},
				{http.MethodPost, tc.post, "{}", tc.write},
			} {
				r := e.do(t, op.method, "/api/v1/"+op.path, op.body, h)
				require.Equal(t, http.StatusOK, r.status, r.raw)
				c := b.last(t)
				assert.Equal(t, "/iot."+tc.backend+".v1."+tc.service+"/"+op.rpc, c.method)
				p, err := e.verifyPrincipalFor(t, c.md, audienceInternal)
				require.NoError(t, err)
				assert.Equal(t, []string{role}, p.Roles)
			}
			b.deny.Store(true)
			r := e.do(t, http.MethodPost, "/api/v1/"+tc.post, "{}", map[string]string{"Authorization": "Bearer " + e.token(t)})
			assert.Equal(t, http.StatusForbidden, r.status, r.raw)
			b.server.Stop()
			r = e.do(t, http.MethodGet, "/api/v1/"+tc.get, "", h)
			assert.Equal(t, http.StatusServiceUnavailable, r.status, r.raw)
			r = e.do(t, http.MethodGet, usersPath, "", h)
			assert.Equal(t, http.StatusOK, r.status, r.raw)
		})
	}
}

func TestSyncWaitMetrics(t *testing.T) {
	t.Parallel()
	b := newPlaneBackend(t, nil)
	e := startEnv(t, envOptions{listeners: map[string]*bufconn.Listener{"command": b.listener}})
	for verb, timeout := range map[string]string{"fetchProperties": "1n", "invokeService": "1H"} {
		h := map[string]string{"Authorization": "Bearer " + e.token(t), "Grpc-Timeout": timeout}
		r := e.do(t, http.MethodPost, "/api/v1/devices/"+sampleID+":"+verb, "{}", h)
		require.Equal(t, http.StatusOK, r.status, r.raw)
		assert.Contains(t, r.raw, "commands/"+sampleID)
		assert.InDelta(t, 33, b.last(t).deadline.Seconds(), 1)
		assert.Contains(t, e.metrics(t), `iot_http_requests_total{code="200",method="POST",route="/api/v1/{device=devices/*}:`+
			verb+`",server="api"} 1`)
	}
	const gauge = `iot_http_request_duration_seconds_count{method="POST",route="*",server="api"}`
	assert.NotContains(t, e.metrics(t), gauge)
	h := map[string]string{"Authorization": "Bearer " + e.token(t)}
	r := e.do(t, http.MethodPost, "/api/v1/devices/"+sampleID+":setProperties", "{}", h)
	require.Equal(t, http.StatusOK, r.status, r.raw)
	assert.Contains(t, e.metrics(t), gauge+" 1")
}

func TestBackendDeadlines(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, method, path, body string
		status                   int
	}{
		{"command", http.MethodPost, "/api/v1/devices/" + sampleID + ":fetchProperties", "{}", http.StatusOK},
		{"iam", http.MethodGet, usersPath, "", http.StatusGatewayTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			b := newPlaneBackend(t, func(ctx context.Context) error {
				// 两个后端以相同的六秒处理时间对比截止时间的实际裁剪。
				timer := time.NewTimer(6 * time.Second)
				defer timer.Stop()
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-timer.C:
					return nil
				}
			})
			e := startEnv(t, envOptions{listeners: map[string]*bufconn.Listener{tc.name: b.listener}})
			begin := time.Now()
			r := e.do(t, tc.method, tc.path, tc.body, map[string]string{"Authorization": "Bearer " + e.token(t)})
			require.Equal(t, tc.status, r.status, r.raw)
			if tc.status == http.StatusGatewayTimeout {
				assert.Equal(t, "TIMEOUT", r.body.Reason)
				assert.InDelta(t, 5, time.Since(begin).Seconds(), 1)
			}
		})
	}
}

// TestCommandShutdown 验证同步等待占位租期、并发重复请求与停止后 20 秒才回包的真实 HTTP 连接。
func TestCommandShutdown(t *testing.T) {
	t.Parallel()
	release := make(chan struct{})
	b := newPlaneBackend(t, func(ctx context.Context) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-release:
			return nil
		}
	})
	db := allocDB(t)
	e := startEnv(t, envOptions{
		listeners: map[string]*bufconn.Listener{"command": b.listener},
		mutate:    func(c *conf.Config) { c.Cache.DB = db },
	})
	rdb := redis.NewClient(&redis.Options{Addr: valkey.Addr, Password: valkey.Password, DB: db})
	t.Cleanup(func() { assert.NoError(t, rdb.Close()) })
	const path = "/api/v1/devices/" + sampleID + ":fetchProperties"
	headers := map[string]string{"Authorization": "Bearer " + e.token(t), "Idempotency-Key": idgen.NewString()}
	ctx, cancel := context.WithCancel(t.Context())
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.baseURL+path, strings.NewReader("{}"))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	var pending errgroup.Group
	pending.Go(func() error {
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			return err
		}
		if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "commands/"+sampleID) {
			return fmt.Errorf("在途请求失败: %s %s", resp.Status, body)
		}
		return nil
	})
	defer func() { cancel(); assert.NoError(t, pending.Wait()) }()
	require.Eventually(t, func() bool { return b.count() == 1 }, 5*time.Second, 10*time.Millisecond)
	keys, err := rdb.Keys(ctx, "iot:apigw:idem:*").Result()
	require.NoError(t, err)
	require.Len(t, keys, 1)
	ttl, err := rdb.PTTL(ctx, keys[0]).Result()
	require.NoError(t, err)
	assert.Greater(t, ttl, 33*time.Second)
	assert.LessOrEqual(t, ttl, 38*time.Second)
	r := e.do(t, http.MethodPost, path, "{}", headers)
	require.Equal(t, http.StatusConflict, r.status, r.raw)
	assert.Equal(t, "in_progress", detail(r, "idempotency_state"))
	assert.Equal(t, 1, b.count())
	e.cancel()
	select {
	case err := <-e.done:
		t.Fatalf("停止时未等待在途请求: %v", err)
	case <-time.After(20 * time.Second):
		close(release)
	}
	require.NoError(t, pending.Wait())
	select {
	case err := <-e.done:
		require.NoError(t, err)
	case <-time.After(15 * time.Second):
		t.Fatal("网关未按期退出")
	}
	assert.NotContains(t, e.logs.String(), "HTTP 优雅停止超时")
}
