package pipeline

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	iamv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/v1"
	"github.com/linxin2429/Starling/pkg/idgen"
)

type fakeIAM struct {
	id, token, key string
	requests       atomic.Int64
	expired        atomic.Bool
}

func newIAM(t *testing.T) (*gateway, *fakeIAM) {
	t.Helper()
	iam := &fakeIAM{id: idgen.NewString(), token: rand.Text(), key: rand.Text()}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		iam.requests.Add(1)
		path := strings.TrimPrefix(r.URL.Path, "/api/v1/")
		w.Header().Set("Content-Type", "application/json")
		if !strings.HasPrefix(path, "auth:") {
			assert.Equal(t, "Bearer "+iam.token, r.Header.Get("Authorization"))
		}
		body, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		iam.response(t, w, r, path, body)
	}))
	t.Cleanup(server.Close)
	return &gateway{base: server.URL, client: server.Client(), platformToken: func() (string, error) { return iam.token, nil }}, iam
}

func sendJSON(t *testing.T, w http.ResponseWriter, m proto.Message) {
	t.Helper()
	b, err := protojson.Marshal(m)
	assert.NoError(t, err)
	_, err = w.Write(b)
	assert.NoError(t, err)
}

func (i *fakeIAM) response(t *testing.T, w http.ResponseWriter, r *http.Request, path string, b []byte) {
	t.Helper()
	auth := &iamv1.AuthTokens{AccessToken: i.token}
	switch path {
	case "auth:login":
		if i.expired.CompareAndSwap(true, false) {
			w.WriteHeader(http.StatusUnauthorized)
			_, err := w.Write([]byte(`{"reason":"PASSWORD_EXPIRED"}`))
			assert.NoError(t, err)
			return
		}
		sendJSON(t, w, &iamv1.LoginResponse{Tokens: auth})
	case "auth:changeExpiredPassword":
		change := new(iamv1.ChangeExpiredPasswordRequest)
		assert.NoError(t, protojson.Unmarshal(b, change))
		assert.NotEqual(t, change.GetPassword(), change.GetNewPassword())
		sendJSON(t, w, &iamv1.ChangeExpiredPasswordResponse{Tokens: auth})
	case "account":
		sendJSON(t, w, &iamv1.Account{Tenant: "tenants/" + i.id, TenantCode: "demo"})
	case "tenants/" + i.id:
		sendJSON(t, w, &iamv1.Tenant{Name: path, Code: "demo", StorageTier: iamv1.StorageTier_STORAGE_TIER_D30})
	case "tenants":
		tenant := new(iamv1.Tenant)
		assert.NoError(t, protojson.Unmarshal(b, tenant))
		assert.Equal(t, "plans/standard", tenant.GetPlan())
		assert.True(t, strings.HasPrefix(tenant.GetCode(), "load-"))
		tenant.Name = "tenants/" + i.id
		tenant.StorageTier = iamv1.StorageTier_STORAGE_TIER_D90
		sendJSON(t, w, tenant)
	default:
		i.apps(t, w, r, path, b)
	}
}

func (i *fakeIAM) apps(t *testing.T, w http.ResponseWriter, r *http.Request, path string, b []byte) {
	t.Helper()
	switch {
	case path == "roles":
		role := new(iamv1.Role)
		assert.NoError(t, protojson.Unmarshal(b, role))
		assert.ElementsMatch(t, permissions(), role.GetPermissions())
		sendJSON(t, w, &iamv1.Role{Name: "roles/" + idgen.NewString()})
	case path == "apps":
		app := new(iamv1.App)
		assert.NoError(t, protojson.Unmarshal(b, app))
		assert.EqualValues(t, 200, app.GetRateLimit().GetRequestsPerSecond())
		assert.EqualValues(t, 400, app.GetRateLimit().GetBurst())
		assert.ElementsMatch(t, permissions(), app.GetScopes())
		sendJSON(t, w, &iamv1.App{Name: "apps/" + idgen.NewString()})
	case strings.HasSuffix(path, "/accessKeys"):
		sendJSON(t, w, &iamv1.AccessKey{AccessKeyId: rand.Text(), SecretAccessKey: i.key})
	case r.Method == http.MethodDelete:
		if strings.HasPrefix(path, "apps/") {
			assert.Equal(t, "true", r.URL.Query().Get("force"))
		}
		w.WriteHeader(http.StatusNoContent)
	case path == "bad":
		w.WriteHeader(http.StatusForbidden)
		_, err := w.Write([]byte("private " + i.key))
		assert.NoError(t, err)
	case path == "broken":
		_, err := w.Write([]byte("not-json"))
		assert.NoError(t, err)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

func TestAccountsResumeAndRevoke(t *testing.T) {
	ctx := t.Context()
	g, iam := newIAM(t)
	smokeLayout := testLayout(t, smoke)
	t.Setenv("IOT_IAM_SEED_PASSWORD", rand.Text())
	entries, err := smokeLayout.prepareAccounts(ctx, g)
	require.NoError(t, err)
	a := entries["demo"]
	require.Equal(t, "iot_d30", a.DB)
	require.Empty(t, a.Password)
	count := iam.requests.Load()
	again, err := smokeLayout.prepareAccounts(ctx, g)
	require.NoError(t, err)
	require.Equal(t, entries, again)
	require.Equal(t, count, iam.requests.Load(), "已有应用和访问密钥时不得重复申请")
	raw, err := os.ReadFile(filepath.Clean(smokeLayout.manifest()))
	require.NoError(t, err)
	require.NotContains(t, string(raw), iam.key)
	require.NotContains(t, string(raw), os.Getenv("IOT_IAM_SEED_PASSWORD"))
	secret, err := os.ReadFile(filepath.Clean(smokeLayout.secret("demo")))
	require.NoError(t, err)
	require.Equal(t, iam.key, string(secret))
	require.NoError(t, os.Remove(smokeLayout.secret("demo")))
	_, err = smokeLayout.prepareAccounts(ctx, g)
	require.ErrorIs(t, err, os.ErrNotExist)
	require.NoError(t, smokeLayout.revokeSmoke(ctx, g))
	_, err = os.Stat(smokeLayout.manifest())
	require.ErrorIs(t, err, os.ErrNotExist)
	a.App = "apps/../../users"
	require.NoError(t, writeJSON(smokeLayout.manifest(), entries))
	require.Error(t, smokeLayout.revokeSmoke(ctx, g))
	a.ID = idgen.NewString()
	require.NoError(t, writeJSON(smokeLayout.manifest(), entries))
	require.Error(t, smokeLayout.revokeSmoke(ctx, g))
}

func TestTenantSetupAndShortLivedToken(t *testing.T) {
	l := testLayout(t, singleBaseline)
	fixtureEnv(t, l)
	ctx := t.Context()
	g, iam := newIAM(t)
	iam.expired.Store(true)
	entries, err := l.prepareAccounts(ctx, g)
	require.NoError(t, err)
	a := entries["load_a"]
	require.Equal(t, iam.id, a.ID)
	require.Equal(t, "iot_d90", a.DB)
	require.NotEmpty(t, a.Password)
	before := a.Role
	a.AccessKey = ""
	require.NoError(t, writeJSON(l.manifest(), entries))
	entries, err = l.prepareAccounts(ctx, g)
	require.NoError(t, err)
	require.Equal(t, before, entries["load_a"].Role)
	server, err := url.Parse(g.base)
	require.NoError(t, err)
	t.Setenv("IOT_APIGW_HTTP_PORT", server.Port())
	token, err := AdminToken(ctx, l.Name, "load_a")
	require.NoError(t, err)
	require.Equal(t, iam.token, token)
	_, err = AdminToken(ctx, l.Name, "no-such-tenant")
	require.Error(t, err)
	require.Error(t, l.revokeSmoke(ctx, g))
	_, err = storageDB(iamv1.StorageTier_STORAGE_TIER_UNSPECIFIED)
	require.Error(t, err)
	_, err = AdminToken(ctx, smoke, "demo")
	require.Error(t, err)
	require.Error(t, DisableTenant(ctx, smoke, "demo", true))
	_, err = Prepare(ctx, smoke)
	require.Error(t, err)
	require.Error(t, DisableTenant(ctx, l.Name, "load_a", true), "缺少本机服务身份")
}

func TestSafeRequests(t *testing.T) {
	ctx := t.Context()
	g, iam := newIAM(t)
	err := g.platform(ctx, http.MethodGet, "bad", nil, nil)
	require.ErrorContains(t, err, "INVALID_RESPONSE")
	require.NotContains(t, err.Error(), iam.key)
	require.ErrorContains(t, g.platform(ctx, http.MethodGet, "broken", nil, new(iamv1.Account)), "解析")
	problem := errors.New("issuer returned no token")
	g.platformToken = func() (string, error) { return "", problem }
	require.ErrorIs(t, g.platform(ctx, http.MethodGet, "bad", nil, nil), problem)
	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, g.request(cancelCtx, http.MethodGet, "bad", iam.token, nil, nil), context.Canceled)
	t.Setenv("IOT_PG_PORT", "24400")
	password := rand.Text() + "&=/"
	raw, err := postgresURL("iot_device", "iot_monitor", password)
	require.NoError(t, err)
	parsed, err := url.Parse(raw)
	require.NoError(t, err)
	got, _ := parsed.User.Password()
	require.Equal(t, password, got)
	require.Equal(t, "127.0.0.1:24400", parsed.Host)
	t.Setenv("IOT_PG_PORT", "other:123")
	_, err = postgresURL("iot_device", "iot_monitor", "")
	require.Error(t, err)
}

type authTransport func(*http.Request) *http.Response

func (f authTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r), nil }

func TestLoginBudget(t *testing.T) {
	for _, tc := range []struct {
		name    string
		limited int
		status  int
		want    int
	}{
		{"both", 1, http.StatusTooManyRequests, 4},
		{"permanent", 100, http.StatusTooManyRequests, 33},
		{"forbidden", 1, http.StatusForbidden, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				seen := map[string]int{}
				token := rand.Text()
				login := "/api/v1/auth:login"
				change := "/api/v1/auth:changeExpiredPassword"
				g := &gateway{base: "http://127.0.0.1", client: &http.Client{Transport: authTransport(func(r *http.Request) *http.Response {
					assert.NoError(t, r.Body.Close())
					path := r.URL.Path
					seen[path]++
					code, body := http.StatusOK, `{"tokens":{"accessToken":"`+token+`"}}`
					switch {
					case seen[path] <= tc.limited:
						code, body = tc.status, `{"reason":"DENIED"}`
					case path == login:
						code, body = http.StatusUnauthorized, `{"reason":"PASSWORD_EXPIRED"}`
					}
					return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(body))}
				})}}
				start := time.Now()
				got, _, err := g.activate(t.Context(), "load-auth", rand.Text())
				assert.Equal(t, tc.want, seen[login]+seen[change])
				if tc.name == "both" {
					require.NoError(t, err)
					assert.Equal(t, token, got)
					assert.Equal(t, 4*time.Second, time.Since(start))
				} else {
					require.Error(t, err)
					assert.Zero(t, seen[change])
					if tc.name == "permanent" {
						require.ErrorIs(t, err, context.DeadlineExceeded)
					}
				}
			})
		})
	}
}

// 网关得知新租户之前只能重发读请求。角色只创建一次，其他错误立即返回。
func TestAwaitTenant(t *testing.T) {
	for _, tc := range []struct {
		name    string
		unknown int
		status  int
		reads   int
		roles   int
		elapsed time.Duration
	}{
		{"arrives", 2, http.StatusServiceUnavailable, 3, 1, 4 * time.Second},
		{"never", 100, http.StatusServiceUnavailable, 8, 0, 15 * time.Second},
		{"forbidden", 1, http.StatusForbidden, 1, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			l := testLayout(t, singleBaseline)
			require.NoError(t, os.MkdirAll(l.dir, 0o700))
			synctest.Test(t, func(t *testing.T) {
				var reads, roles int
				g := &gateway{base: "http://127.0.0.1", client: &http.Client{Transport: authTransport(func(r *http.Request) *http.Response {
					assert.NoError(t, r.Body.Close())
					code, body := http.StatusOK, `{"name":"stub","accessKeyId":"stub","secretAccessKey":"stub"}`
					switch r.URL.Path {
					case "/api/v1/account":
						assert.Equal(t, http.MethodGet, r.Method)
						reads++
						if reads <= tc.unknown {
							code, body = tc.status, `{"reason":"UNAVAILABLE"}`
						}
					case "/api/v1/roles":
						roles++
					}
					return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(body))}
				})}}
				start := time.Now()
				err := l.finishAccount(t.Context(), g, rand.Text(), "load_a", accounts{"load_a": {Code: "load-a"}})
				assert.Equal(t, tc.reads, reads)
				assert.Equal(t, tc.roles, roles)
				assert.Equal(t, tc.elapsed, time.Since(start))
				if tc.roles > 0 {
					require.NoError(t, err)
				} else {
					require.ErrorContains(t, err, "等待网关得知 load_a 租户")
				}
			})
		})
	}
}

func TestPartialAccountSetup(t *testing.T) {
	ctx := t.Context()
	l := testLayout(t, singleBaseline)
	fixtureEnv(t, l)
	g, iam := newIAM(t)
	for _, body := range []string{"[]", "null", "{"} {
		require.NoError(t, privateWrite(l.manifest(), []byte(body)))
		_, err := l.prepareAccounts(ctx, g)
		require.Error(t, err)
	}
	_, err := AdminToken(ctx, l.Name, "load_a")
	require.Error(t, err)
	require.Error(t, DisableTenant(ctx, l.Name, "load_a", true))
	require.NoError(t, os.Remove(l.manifest()))
	missing := "load-missing"
	require.NoError(t, writeJSON(l.manifest(), accounts{"load_a": {Code: missing, ID: "not-a-uuid"}}))
	require.Error(t, DisableTenant(ctx, l.Name, "load_a", true))
	require.Error(t, DisableTenant(ctx, l.Name, "load_b", true))
	t.Setenv("IOT_APIGW_HTTP_PORT", "invalid")
	_, err = AdminToken(ctx, l.Name, "load_a")
	require.ErrorContains(t, err, "IOT_APIGW_HTTP_PORT")
	require.Zero(t, iam.requests.Load())
	require.NoError(t, os.Remove(l.manifest()))
	token := iam.token
	all := accounts{"load_a": {Code: "load-a"}}
	rejection := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(rejection.Close)
	denied := &gateway{base: rejection.URL, client: rejection.Client(), platformToken: g.platformToken}
	_, err = l.prepareAccounts(ctx, denied)
	require.ErrorContains(t, err, "准备 load_a")
	require.ErrorContains(t, l.finishAccount(ctx, denied, "", "load_a", all), "404")
	require.ErrorContains(t, l.ensureApplication(ctx, denied, token, "load_a", all), "创建压测角色")
	all["load_a"].Role = "roles/" + idgen.NewString()
	require.ErrorContains(t, l.ensureApplication(ctx, denied, token, "load_a", all), "创建压测应用")
	all["load_a"].App = "apps/" + idgen.NewString()
	require.ErrorContains(t, l.ensureApplication(ctx, denied, token, "load_a", all), "创建压测访问密钥")
	require.NoFileExists(t, l.secret("load_a"))
	require.NoError(t, l.ensureApplication(ctx, g, token, "load_a", all))
	require.Equal(t, iam.key, readTestSecret(t, l.secret("load_a")))
}

func readTestSecret(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Clean(path))
	require.NoError(t, err)
	return string(data)
}

func TestSmokeRevokeIncompleteManifest(t *testing.T) {
	ctx := t.Context()
	l := testLayout(t, smoke)
	fixtureEnv(t, l)
	g, iam := newIAM(t)
	require.ErrorIs(t, l.revokeSmoke(ctx, g), os.ErrNotExist)
	require.NoError(t, writeJSON(l.manifest(), accounts{"demo": {Code: "other"}}))
	require.ErrorContains(t, l.revokeSmoke(ctx, g), "记录无效")
	a := &account{Code: "demo", ID: iam.id}
	require.NoError(t, writeJSON(l.manifest(), accounts{"demo": a}))
	rejection := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(rejection.Close)
	denied := &gateway{base: rejection.URL, client: rejection.Client(), platformToken: g.platformToken}
	require.Error(t, l.revokeSmoke(ctx, denied))
	require.FileExists(t, l.manifest())
	_, err := a.admin(ctx, g)
	require.NoError(t, err)
	require.NoError(t, l.revokeSmoke(ctx, g))
	require.NoFileExists(t, l.manifest())
}

func TestPoolAssignmentTampering(t *testing.T) {
	ctx := t.Context()
	l := testLayout(t, singleBaseline)
	g, iam := newIAM(t)
	entries, err := l.prepareAccounts(ctx, g)
	require.NoError(t, err)
	initial := *entries["load_a"]
	requests := iam.requests.Load()
	for name, alter := range map[string]func(*account){
		"invalid": func(a *account) { a.ID = "malformed" },
		"zero":    func(a *account) { a.ID = "00000000-0000-0000-0000-000000000000" },
		"swapped": func(a *account) { a.Pool = map[string]string{"p0": "p1", "p1": "p0"}[a.Pool] },
		"demo":    func(a *account) { a.Code = "demo" },
	} {
		t.Run(name, func(t *testing.T) {
			candidate := initial
			alter(&candidate)
			require.NoError(t, writeJSON(l.manifest(), accounts{"load_a": &candidate}))
			_, err := l.prepareAccounts(ctx, g)
			require.Error(t, err)
			require.Equal(t, requests, iam.requests.Load())
		})
	}
}
