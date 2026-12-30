package pipeline

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	productv1 "github.com/linxin2429/Starling/api/gen/go/iot/product/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/session"
)

func timedFault(t *testing.T, name string) (*experiment, *serviceModel) {
	t.Helper()
	e, m := virtualFault(t, name)
	at := e.clk.Now()
	e.sim = timedFixture(t, e.l, at)
	end := at.Add(15 * time.Minute)
	e.t = timeline{Phases: []period{
		{"steady", at.UnixMilli(), end.UnixMilli(), true},
		{"drain", end.UnixMilli(), end.Add(time.Minute).UnixMilli(), false},
	}}
	e.monitor = testMonitor(t, func(w http.ResponseWriter, r *http.Request) {
		data := `{"value":[1070,"6"]}`
		if strings.Contains(r.URL.Query().Get("query"), "degraded") {
			end, err := time.Parse(time.RFC3339Nano, r.URL.Query().Get("time"))
			assert.NoError(t, err)
			var samples []string
			for sec := int64(1050); sec <= end.Unix(); sec += 15 {
				samples = append(samples, "["+strconv.FormatInt(sec, 10)+`,"2"]`)
			}
			values := strings.Join(samples, ",")
			data = `{"metric":{"instance":"p1"},"values":[` + strings.Replace(values, `"2"`, `"1"`, 1) +
				`]}, {"metric":{"instance":"p2"},"values":[` + values + `]}`
		}
		_, err := io.WriteString(w, `{"status":"success","data":{"result":[`+data+`]}}`)
		assert.NoError(t, err)
	})
	return e, m
}

func TestKillObservesLeaseAndPresence(t *testing.T) {
	e, m := timedFault(t, killConnector)
	r := miniredis.RunT(t)
	password := rand.Text()
	r.RequireUserAuth("reader", password)
	t.Setenv("IOT_VALKEY_PORT", r.Port())
	t.Setenv("IOT_VALKEY_READER_PASSWORD", password)
	spare := e.clk.Now().Add(70 * time.Second)
	_, err := r.ZAdd(session.NodeIndexKey(), float64(spare.UnixMilli()), "connector-load-1-abc123")
	require.NoError(t, err)
	require.NoError(t, e.inject(t.Context()))
	require.Equal(t, spare.UnixMilli(), e.r.Events["lease_expired"])
	require.Equal(t, 6.0, e.r.Metrics["presence.connector"])
	for _, v := range m.states {
		require.True(t, v.Running)
	}
	content, err := os.ReadFile(filepath.Clean(filepath.Join(e.l.runDir, "commands")))
	require.NoError(t, err)
	require.Contains(t, string(content), "--at "+spare.Add(time.Minute).Format(time.RFC3339Nano))
	_, err = lease(t.Context(), "connector-load-4")
	require.ErrorIs(t, err, errInvalid)
}

func TestDebounceFaults(t *testing.T) {
	for _, tc := range []struct {
		name  string
		after time.Duration
	}{
		{"processor", 90 * time.Second}, {"scheduler", 82 * time.Second}, {"valkey", 190 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, m := timedFault(t, debounce)
			e.l.fault = tc.name
			at := e.clk.Now().Add(63 * time.Second)
			sampleDebounce(t, e, at)
			require.NoError(t, e.inject(t.Context()))
			require.Equal(t, at.UnixMilli(), e.r.Events["fault"])
			for _, v := range m.states {
				require.True(t, v.Running)
			}
			require.Equal(t, "scheduler=1,quota=1,product_config=1,session_read=1", e.degraded)
			content, err := os.ReadFile(filepath.Clean(filepath.Join(e.l.runDir, "commands")))
			require.NoError(t, err)
			instant := "--at " + at.Add(tc.after).Format(time.RFC3339Nano)
			require.Equal(t, 2, strings.Count(string(content), instant))
			require.Contains(t, string(content), "--wait 0s --fault "+tc.name+" --degraded "+e.degraded+" "+instant)
			require.FileExists(t, filepath.Join(e.l.runDir, "verify-offline-deadline.json"))
			require.Equal(t, 1.0, e.r.Metrics["debounce.pending"])
			require.NoError(t, e.sim.verify(t.Context(), e.degraded))
			require.FileExists(t, filepath.Join(e.l.runDir, "verify-offline.json"))
		})
	}
}

func scriptGateway(t *testing.T, e *experiment, x, y Product) func(string) int64 {
	t.Helper()
	versions := map[string]*atomic.Int64{x.ID: {}, y.ID: {}}
	versions[x.ID].Store(2)
	versions[y.ID].Store(1)
	token := rand.Text()
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := strings.TrimPrefix(r.URL.Path, "/api/v1/")
		if path == "auth:login" {
			sendJSON(t, w, &iamv1.LoginResponse{Tokens: &iamv1.AuthTokens{AccessToken: token}})
			return
		}
		assert.Equal(t, "Bearer "+token, r.Header.Get("Authorization"))
		id, action, _ := strings.Cut(strings.TrimPrefix(path, "products/"), "/")
		v := versions[id]
		if !assert.NotNil(t, v) {
			return
		}
		body, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		switch action {
		case "":
			assert.Equal(t, http.MethodGet, r.Method)
			sendJSON(t, w, &productv1.Product{ScriptVersion: v.Load()})
		case "scriptDraft":
			assert.Equal(t, http.MethodPatch, r.Method)
			assert.Equal(t, "source", r.URL.Query().Get("updateMask"))
			draft := new(productv1.ScriptDraft)
			assert.NoError(t, protojson.Unmarshal(body, draft))
			assert.Contains(t, draft.GetSource(), e.l.runID)
			draft.Etag = id
			sendJSON(t, w, draft)
		case "scriptDraft:publish":
			assert.Equal(t, http.MethodPost, r.Method)
			req := new(productv1.PublishScriptDraftRequest)
			assert.NoError(t, protojson.Unmarshal(body, req))
			assert.Equal(t, id, req.GetEtag())
			v.Add(1)
			sendJSON(t, w, &productv1.ScriptVersion{Name: "products/" + id + "/scriptVersions/2"})
		default:
			t.Errorf("未知请求 %s", path)
		}
	}))
	t.Cleanup(s.Close)
	e.g = &gateway{base: s.URL, client: s.Client()}
	return func(id string) int64 { return versions[id].Load() }
}

func scriptLogs(t *testing.T, e *experiment, m *serviceModel, p Product, message string) {
	t.Helper()
	line, err := json.Marshal(circuit{Time: e.clk.Now(), Msg: message, Tenant: p.TenantID, Product: p.ID, Version: p.Version})
	require.NoError(t, err)
	e.containers.run = func(ctx context.Context, args ...string) ([]byte, error) {
		if args[0] == "logs" {
			return line, nil
		}
		return m.engine(ctx, args...)
	}
}

func TestScriptVersionIsolation(t *testing.T) {
	e, m := timedFault(t, scriptLoop)
	x := Product{Tenant: "a", Alias: "x", TenantID: idgen.NewString(), ID: idgen.NewString(), Version: 2}
	y := Product{Tenant: "a", Alias: "y", TenantID: x.TenantID, ID: idgen.NewString(), Version: 1}
	e.cat.Products = []Product{x, y}
	e.t.Phases[0].Name = "fault"
	version := scriptGateway(t, e, x, y)
	scriptLogs(t, e, m, x, "脚本熔断打开")
	require.NoError(t, e.inject(t.Context()))
	require.EqualValues(t, 3, version(x.ID))
	require.EqualValues(t, 2, version(y.ID))
	require.Equal(t, e.r.Events["x_circuit_open"], e.r.Events["x_published"])
	e.cat.Products[1].ID = x.ID
	_, err := e.pair(t.Context())
	require.ErrorIs(t, err, errInvalid)
}

func TestProxyPressureRequiresInterruption(t *testing.T) {
	e, m := timedFault(t, scriptAlloc)
	x := Product{Tenant: "a", TenantID: idgen.NewString(), ID: idgen.NewString(), Version: 2}
	e.cat.Products = []Product{x, {Tenant: "e", TenantID: idgen.NewString(), ID: idgen.NewString(), Version: 1}}
	e.t.Phases[0].Name = "crash"
	scriptLogs(t, e, m, x, "脚本版本熔断打开")
	count := atomic.Int64{}
	e.monitor = promMonitor(t, func(expr, _ string) string {
		assert.Contains(t, expr, "iot_scriptclient_tenant_circuit_open_total")
		return strconv.FormatInt(count.Add(1), 10)
	})

	vs, err := e.pool(t.Context())
	require.NoError(t, err)
	e.proxy = &crashProxy{c: e.containers, scripts: vs[:1]}
	require.NoError(t, e.proxy.open(t.Context(), "p0"))
	t.Cleanup(func() { require.NoError(t, e.proxy.close(context.Background())) })
	require.FileExists(t, e.proxy.override)
	body, err := os.ReadFile(filepath.Clean(e.proxy.override))
	require.NoError(t, err)
	require.Contains(t, string(body), "IOT_PROCESSOR_SCRIPT__POOLS__P0__TARGET")
	require.Contains(t, string(body), "load-script-proxy=127.0.0.1")
	require.ErrorIs(t, e.inject(t.Context()), errInvalid)
	require.EqualValues(t, 2, count.Load())
	require.Positive(t, e.r.Events["a_circuit_open"])
	require.Zero(t, e.r.Metrics["proxy.kills"])
}

func TestValidateMinuteLoad(t *testing.T) {
	l := testLayout(t, baseline)
	r := report{Valid: true, ID: l.runID, Scenario: l.Name, Devices: l.devices()}
	require.ErrorIs(t, r.check(l, nil), errInvalid)
	for i := range 30 {
		r.Minutes = append(r.Minutes, loadMinute{Phase: "steady", At: int64(i+1) * 60000, Actual: 600000})
	}
	require.NoError(t, r.check(l, nil))
	r.Minutes[21].Actual = 594000
	require.NoError(t, r.check(l, nil))
	r.Minutes[21].Actual--
	require.ErrorIs(t, r.check(l, nil), errInvalid)
	r.Minutes[21].Actual = 600000
	r.Minutes[7].At++
	require.ErrorIs(t, r.check(l, nil), errInvalid)
}

func TestPauseTargets(t *testing.T) {
	e, m := timedFault(t, redelivery)
	at := e.clk.Now()
	require.NoError(t, e.pauseTargets(t.Context()))
	for i := range 5 {
		name := "pause_" + strconv.Itoa(i+1)
		require.Equal(t, at.Add(time.Duration(i+1)*time.Minute).UnixMilli(), e.r.Events[name])
	}
	require.Equal(t, 5*time.Minute+6*time.Second, e.clk.Since(at))
	require.Len(t, m.states, 4)
	for _, state := range m.states {
		require.False(t, state.Paused)
	}
	for _, name := range []string{"pause ", "unpause "} {
		n := 0
		for _, cmd := range m.commands {
			if strings.HasPrefix(cmd, name) {
				n++
			}
		}
		require.Equal(t, 5, n)
	}
}

func TestReconnectRejectsUnusableObserver(t *testing.T) {
	e, m := timedFault(t, reconnect)
	ctx := t.Context()
	require.ErrorContains(t, e.inject(ctx), "产品清单")
	alias := e.l.Tenants[0]
	e.cat.Products = []Product{{Tenant: alias, ID: idgen.NewString(), TenantID: idgen.NewString()}}
	e.users[alias] = &account{Code: "load-reconnect", Password: rand.Text()}
	e.g, _ = newIAM(t)
	t.Setenv("IOT_PG_PORT", "invalid")
	require.ErrorContains(t, e.inject(ctx), "IOT_PG_PORT")
	require.Empty(t, m.commands)
}

func TestFailClosedProxyAddress(t *testing.T) {
	e, m := timedFault(t, scriptAlloc)
	ctx := t.Context()
	e.containers.run = func(ctx context.Context, args ...string) ([]byte, error) {
		if args[0] == "inspect" && strings.Contains(args[2], "NetworkSettings") {
			return []byte(`{"otherproject_default":{"IPAddress":"10.0.0.2","Gateway":"10.0.0.1"}}`), nil
		}
		return m.engine(ctx, args...)
	}
	p, err := e.openProxy(ctx)
	require.Nil(t, p)
	require.ErrorContains(t, err, "本项目的私网地址")
	require.Len(t, m.commands, 1)
}

func TestFaultRequiresTopology(t *testing.T) {
	for _, name := range []string{scriptDown, scriptMedium, scriptTenant, scriptLoop, debounce, killConnector} {
		t.Run(name, func(t *testing.T) {
			e, _ := virtualFault(t, name)
			var seen []string
			failure := errors.New("docker query failed")
			e.containers.run = func(_ context.Context, args ...string) ([]byte, error) {
				seen = append(seen, args[0])
				return nil, failure
			}
			require.ErrorIs(t, e.inject(t.Context()), failure)
			require.Equal(t, []string{"ps"}, seen)
			require.Empty(t, e.r.Events)
		})
	}
}

func TestFaultRequiresScheduledWindow(t *testing.T) {
	for _, name := range []string{smoke, scriptDown, scriptMedium, scriptTenant, debounce, killConnector, reconnect, redelivery, columnSets} {
		t.Run(name, func(t *testing.T) {
			e, m := virtualFault(t, name)
			require.Error(t, e.inject(t.Context()))
			require.Empty(t, e.r.Events)
			for _, cmd := range m.commands {
				require.True(t, strings.HasPrefix(cmd, "ps "))
			}
		})
	}
}

func TestPresenceMismatch(t *testing.T) {
	e, _ := timedFault(t, debounce)
	ctx := t.Context()
	e.monitor = promMonitor(t, func(_, _ string) string { return "5" })
	require.ErrorIs(t, e.presence(ctx, e.clk.Now()), errFailed)
	require.Equal(t, 6.0, e.r.Metrics["presence.connected"])
	require.Equal(t, 5.0, e.r.Metrics["presence.connector"])
	e.monitor = promMonitor(t, func(_, _ string) string { return "NaN" })
	require.ErrorIs(t, e.presence(ctx, e.clk.Now()), errInvalid)
	require.NoError(t, os.Remove(filepath.Join(e.l.runDir, "verify-presence.json")))
	require.ErrorIs(t, e.presence(ctx, e.clk.Now()), os.ErrNotExist)
}

func TestExpiredLeaseAlwaysRestoresConnector(t *testing.T) {
	e, m := timedFault(t, killConnector)
	r := miniredis.RunT(t)
	password := rand.Text()
	r.RequireUserAuth("reader", password)
	t.Setenv("IOT_VALKEY_PORT", r.Port())
	t.Setenv("IOT_VALKEY_READER_PASSWORD", password)
	_, err := r.ZAdd(session.NodeIndexKey(), float64(e.clk.Now().UnixMilli()), "connector-load-1-abcdef")
	require.NoError(t, err)
	require.ErrorIs(t, e.inject(t.Context()), errInvalid)
	require.Contains(t, e.r.Events, "kill")
	require.NotContains(t, e.r.Events, "lease_expired")
	require.Len(t, m.states, 1)
	for _, state := range m.states {
		require.True(t, state.Running)
	}
	t.Setenv("IOT_VALKEY_PORT", "invalid")
	_, err = lease(t.Context(), "connector-load-1")
	require.ErrorContains(t, err, "IOT_VALKEY_PORT")
}

func TestLoopNeedsSameVersionAndCircuit(t *testing.T) {
	e, m := timedFault(t, scriptLoop)
	ctx := t.Context()
	require.ErrorContains(t, e.inject(ctx), "产品清单")
	x := Product{Tenant: "a", Alias: "x", TenantID: idgen.NewString(), ID: idgen.NewString(), Version: 2}
	y := Product{Tenant: "a", Alias: "y", TenantID: x.TenantID, ID: idgen.NewString(), Version: 1}
	e.cat.Products = []Product{x}
	_, err := e.pair(ctx)
	require.ErrorContains(t, err, "a/y")
	e.cat.Products = append(e.cat.Products, y)
	versions := scriptGateway(t, e, x, y)
	e.t.Phases[0].Name = "fault"
	e.t.Phases[0].End = e.t.Phases[0].Start + 31000
	scriptLogs(t, e, m, y, "脚本熔断打开")
	require.ErrorIs(t, e.inject(ctx), errInvalid)
	require.EqualValues(t, 2, versions(y.ID))
	require.EqualValues(t, 2, versions(x.ID))
	require.Empty(t, e.r.Events)
	require.NoError(t, e.publish(ctx, y))
	_, err = e.pair(ctx)
	require.ErrorIs(t, err, errInvalid)
}

func TestScriptSetupFailsBeforeInjection(t *testing.T) {
	ctx := t.Context()
	e, m := virtualFault(t, scriptAlloc)
	require.ErrorContains(t, e.live(ctx, e.inspect), "产品清单")
	x := Product{Tenant: "e", TenantID: idgen.NewString(), ID: idgen.NewString()}
	e.users["e"] = &account{Pool: "p0"}
	e.cat.Products = []Product{x}
	require.ErrorIs(t, e.live(ctx, e.inspect), os.ErrNotExist)
	require.Empty(t, e.r.Events)
	require.Empty(t, e.r.Metrics)
	require.Len(t, m.commands, 2)
	failure := errors.New("network query failed")
	e.containers.run = func(ctx context.Context, args ...string) ([]byte, error) {
		if args[0] == "inspect" {
			return nil, failure
		}
		return m.engine(ctx, args...)
	}
	_, err := e.calibrate(ctx)
	require.ErrorIs(t, err, failure)
	e.users["e"].Pool = "missing"
	_, err = e.calibrate(ctx)
	require.Error(t, err)
}

func TestNoScriptTenantCircuit(t *testing.T) {
	e, _ := timedFault(t, scriptAlloc)
	ctx := t.Context()
	require.ErrorContains(t, e.inject(ctx), "产品清单")
	x := Product{Tenant: "a", TenantID: idgen.NewString(), ID: idgen.NewString()}
	e.cat.Products = []Product{x}
	require.ErrorContains(t, e.inject(ctx), "产品清单")
	e.cat.Products = append(e.cat.Products, Product{Tenant: "e", TenantID: idgen.NewString(), ID: idgen.NewString()})
	require.Error(t, e.inject(ctx))
	vs, err := e.pool(ctx)
	require.NoError(t, err)
	callers, err := e.containers.replicas(ctx, "processor", 2)
	require.NoError(t, err)
	e.proxy = &crashProxy{c: e.containers, scripts: vs, callers: callers}
	e.t.Phases[0].Name = "crash"
	e.t.Phases[0].End = e.t.Phases[0].Start + 61000
	require.ErrorIs(t, e.inject(ctx), errInvalid)
	require.Contains(t, e.r.Events, "proxy_start")
	require.NotContains(t, e.r.Events, "proxy_stop")
	require.NoError(t, e.containers.control(ctx, "stop", vs...))
	require.ErrorIs(t, e.proxy.unchanged(ctx, e.clk.Now()), errFailed)
}
