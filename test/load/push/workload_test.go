package push

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	pushv1 "github.com/linxin2429/Starling/api/gen/go/iot/push/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
)

func TestDeviceFiles(t *testing.T) {
	alias := map[string]string{"a": first}
	id := idgen.NewString()
	line := `{"device_id":"` + id + `","product_id":"a"}`
	pools, err := devices(strings.NewReader(line), alias)
	require.NoError(t, err)
	require.Equal(t, []string{"devices/" + id}, pools[first])
	for _, bad := range []string{"no", `{"device_id":"xyz","product_id":"a"}`, `{}`, line + "\n" + line} {
		_, err := devices(strings.NewReader(bad), alias)
		require.Error(t, err)
	}
	_, err = pages("slow", pools)
	require.Error(t, err)
}

func TestPlanDistribution(t *testing.T) {
	pools := map[string][]string{}
	for _, tenant := range []string{first, second} {
		devices := make([]string, 50000)
		for i := range devices {
			devices[i] = tenant + "/" + strconv.Itoa(i)
		}
		pools[tenant] = devices
	}
	plan, err := pages("slow", pools)
	require.NoError(t, err)
	require.Len(t, plan, 10000)
	_, err = pages("rolling", pools)
	require.ErrorContains(t, err, "5000 台")
	_, err = pages("unknown", pools)
	require.Error(t, err)
	small := map[string][]string{first: pools[first][:5000], second: pools[second][:5000]}
	for _, mode := range []string{"rolling", "blackhole", "device", "nats"} {
		light, err := pages(mode, small)
		require.NoError(t, err)
		require.Len(t, light, 10000)
	}
	counts := map[pace]int{}
	sources := map[string]int{}
	revoked := 0
	seen := map[string]struct{}{}
	for _, p := range plan {
		if p.revoked() {
			revoked++
		}
		counts[p.pace]++
		sources[p.source().String()]++
		clear(seen)
		prefix := p.tenant + "/"
		for _, id := range p.sub.GetDevices() {
			if !strings.HasPrefix(id, prefix) {
				t.Fatal("跨租户订阅")
			}
			seen[id] = struct{}{}
		}
		if p.pace == limited {
			require.Len(t, seen, 500)
		} else {
			require.Len(t, seen, 20)
		}
	}
	require.Equal(t, 5200, revoked)
	require.Equal(t, map[pace]int{normal: 9000, limited: 100, stopped: 900}, counts)
	require.Len(t, sources, 62)
	for _, n := range sources {
		require.Less(t, n, 200)
	}
	require.Len(t, subscription("adapter", plan[1], pools[first]).GetTypes(), 3)
	require.Len(t, subscription("connector", plan[1], pools[first]).GetTypes(), 2)
}

func fakeAPI(t *testing.T) (*gateway, *atomic.Int32) {
	t.Helper()
	var created atomic.Int32
	pair := `{"tokens":{"accessToken":"` + rand.Text() + `","refreshToken":"` + rand.Text() + `"}}`
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.URL.Path, "/auth:") && r.Header.Get("Authorization") == "" {
			w.WriteHeader(401)
			_, _ = io.WriteString(w, `{"reason":"NO_LOGIN"}`)
			return
		}
		switch r.URL.Path {
		case "/api/v1/departments", "/api/v1/roles", "/api/v1/users":
			n := created.Add(1)
			_, _ = fmt.Fprintf(w, `{"name":"%s/%d"}`, strings.TrimPrefix(r.URL.Path, "/api/v1/"), n)
		case "/api/v1/auth:changeExpiredPassword", "/api/v1/auth:login", "/api/v1/auth:refreshToken":
			_, _ = io.WriteString(w, pair)
		case "/api/v1/devices/d":
			if r.URL.Query().Get("updateMask") != "department" || r.Method != http.MethodPatch {
				t.Error("设备必须只更新部门")
			}
		case "/api/v1/users/4:forceLogout":
			w.WriteHeader(204)
		case "/api/v1/latestProperties:batchGet":
			if len(r.URL.Query()["names"]) > 100 {
				t.Error("最新值请求未切批")
			}
			_, _ = io.WriteString(w, `{"latestProperties":[{"name":"devices/d/latestProperties","samples":[{"propertyId":"p","value":{"intValue":"9007199254740993"},"ts":"100"}]}]}`)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(ts.Close)
	return &gateway{base: ts.URL, http: ts.Client(), baselines: make(chan struct{}, 1)}, &created
}

func TestAccountPersistenceAndRefresh(t *testing.T) {
	g, count := fakeAPI(t)
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "users.json")
	_, err := loadAccounts(path, "demo")
	require.Error(t, err)
	a, err := loadAccounts(path, "load-a")
	require.NoError(t, err)
	err = g.setupUsers(ctx, "", path, a, []string{"devices/d"}, 2)
	require.EqualError(t, err, "网关 HTTP 401 (NO_LOGIN)")
	for range 2 {
		require.NoError(t, g.setupUsers(ctx, "owner", path, a, []string{"devices/d"}, 2))
		require.EqualValues(t, 5, count.Load())
		users, err := g.signIn(ctx, path, a)
		require.NoError(t, err)
		require.Len(t, users, 2)
		l := users[0]
		_, err = l.refresh(ctx)
		require.NoError(t, err)
		require.EqualValues(t, 1, l.refreshes.Load())
		l.forbidden.Store(true)
		_, err = l.refresh(ctx)
		require.Error(t, err)
		require.True(t, l.lateRefresh.Load())
		info, err := os.Stat(path)
		require.NoError(t, err)
		require.EqualValues(t, 0o600, info.Mode().Perm())
		a, err = loadAccounts(path, "load-a")
		require.NoError(t, err)
		require.Empty(t, a.Users[0].Initial)
	}
	require.NoError(t, g.kick(ctx, "owner", a.Users[0]))
	_, err = loadAccounts(path, "load-b")
	require.Error(t, err)
}

func TestLatestBaseline(t *testing.T) {
	g, _ := fakeAPI(t)
	a := &accounts{Tenant: "load-a", Users: []user{{Name: "u", Username: "u"}}}
	users, err := g.signIn(t.Context(), "", a)
	require.NoError(t, err)
	l := users[0]
	s := &pushv1.Subscription{Types: []pushv1.UpdateType{pushv1.UpdateType_UPDATE_TYPE_PROPERTY}}
	for i := range 201 {
		s.Devices = append(s.Devices, "devices/"+strconv.Itoa(i))
	}
	got, err := l.baseline(t.Context(), s, s.GetTypes())
	require.NoError(t, err)
	require.Len(t, got, 3)
	require.Equal(t, "devices/d", got[0].GetProperty().GetDevice())
	require.EqualValues(t, 9007199254740993, got[0].GetProperty().GetSamples()[0].GetValue().GetIntValue())
	got, err = l.baseline(t.Context(), s, nil)
	require.NoError(t, err)
	require.Empty(t, got)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = l.baseline(ctx, s, s.GetTypes())
	require.ErrorIs(t, err, context.Canceled)
	var d denied
	err = g.call(t.Context(), "owner", http.MethodGet, "missing", nil, nil)
	require.True(t, errors.As(err, &d))
	require.Equal(t, 404, d.status)
}

func TestSetupPacing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk := clock.Real()
		start := clk.Now()
		g := newGateway("", nil, clk)
		for range 31 {
			require.NoError(t, g.loginRate.wait(t.Context()))
		}
		require.Equal(t, time.Minute, clk.Since(start))
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		require.ErrorIs(t, g.loginRate.wait(ctx), context.Canceled)
	})
}

func TestSetupRetriesAndInitialRefresh(t *testing.T) {
	var calls atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) <= 2 {
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = io.WriteString(w, `{"reason":"RATE_LIMITED"}`)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer ts.Close()
	ctx := t.Context()
	g := &gateway{base: ts.URL, http: ts.Client()}
	require.NoError(t, g.provision(ctx, "", http.MethodPost, "auth:login", nil, nil))
	require.EqualValues(t, 3, calls.Load())

	g, _ = fakeAPI(t)
	start := time.Unix(1800000000, 0)
	old := newLogin(g, &iamv1.AuthTokens{AccessTokenExpireTime: timestamppb.New(start)})
	fresh := newLogin(g, &iamv1.AuthTokens{AccessTokenExpireTime: timestamppb.New(start.Add(10 * time.Minute))})
	logins := []*login{old, fresh}
	require.NoError(t, prepareLogins(ctx, &pacing{}, logins, start.Add(3*time.Minute)))
	require.NotSame(t, old, logins[0])
	require.EqualValues(t, 1, old.refreshes.Load())
	require.EqualValues(t, 0, logins[0].refreshes.Load())
	require.Same(t, fresh, logins[1])
}

func TestGatewayStaysLocal(t *testing.T) {
	g, _ := fakeAPI(t)
	for _, path := range []string{"../admin", "devices/%2e%2e/root", "devices/%"} {
		err := g.call(t.Context(), "", http.MethodGet, path, nil, nil)
		require.ErrorContains(t, err, "资源路径")
	}
	g.base = "http://example.invalid:18082"
	err := g.call(t.Context(), "", http.MethodGet, "users", nil, nil)
	require.ErrorContains(t, err, "回环网关")
}
