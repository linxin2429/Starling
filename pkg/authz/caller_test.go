package authz

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/principal"
)

const (
	methodResolve = "/iot.test.v1.InternalService/Resolve"
	methodCount   = "/iot.test.v1.InternalService/Count"
)

// methodStream 让 grpc.Method(ctx) 返回指定方法名（模拟服务端调用上下文）。
type methodStream struct{ method string }

func (s methodStream) Method() string             { return s.method }
func (methodStream) SetHeader(metadata.MD) error  { return nil }
func (methodStream) SendHeader(metadata.MD) error { return nil }
func (methodStream) SetTrailer(metadata.MD) error { return nil }
func methodCtx(method string) context.Context {
	return grpc.NewContextWithServerTransportStream(context.Background(), methodStream{method: method})
}

// callRecorder 记录 CallObserver 回调。
type callRecorder struct {
	mu    sync.Mutex
	calls []string
}

func (r *callRecorder) observe(caller, method, result string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, caller+" "+method+" "+result)
}

func (r *callRecorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.calls...)
}

func service(name string) *principal.Principal {
	return &principal.Principal{Type: principal.TypeService, ID: name}
}

func newCallerAuthorizer(t *testing.T, rec *callRecorder) *CallerAuthorizer {
	t.Helper()
	a, err := NewCallerAuthorizer(New(newFakeProvider(), WithStrictServiceScopes()), map[string][]string{
		"apigw":  {"iam:accessKey:resolve"},
		"device": {"product:product:resolve", "product:productDevice:*"},
		"empty":  nil,
	}, []string{methodResolve, methodCount}, rec.observe)
	require.NoError(t, err)
	return a
}

func TestCallerAuthorizerAuthorize(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		p      *principal.Principal
		method string
		perm   string
		denied bool
		call   string // 期望的回调；空表示不回调
	}{
		{
			name: "service_allowed", p: service("device"), method: methodResolve, perm: "product:product:resolve",
			call: "device " + methodResolve + " allowed",
		},
		{
			name: "service_wildcard_allowed", p: service("device"), method: methodCount,
			perm: "product:productDevice:count", call: "device " + methodCount + " allowed",
		},
		{
			name: "service_permission_not_granted", p: service("apigw"), method: methodResolve,
			perm: "product:product:resolve", denied: true, call: "apigw " + methodResolve + " denied",
		},
		{
			name: "service_without_permissions", p: service("empty"), method: methodResolve,
			perm: "product:product:resolve", denied: true, call: "empty " + methodResolve + " denied",
		},
		{
			name: "unknown_service", p: service("rogue"), method: methodResolve, perm: "product:product:resolve",
			denied: true, call: "unknown " + methodResolve + " denied",
		},
		{
			name: "service_named_unknown", p: service(UnknownCaller), method: methodCount,
			perm: "product:product:resolve", denied: true, call: "unknown " + methodCount + " denied",
		},
		{name: "user_delegated_allowed", p: user("t1", "viewer"), method: methodResolve, perm: "device:device:read"},
		{
			name: "user_delegated_denied", p: user("t1", "viewer"), method: methodResolve,
			perm: "device:device:update", denied: true,
		},
		{
			name: "app_delegated", p: &principal.Principal{Type: principal.TypeApp, ID: "a1", TenantID: "t1"},
			method: methodResolve, perm: "device:device:read", denied: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			rec := &callRecorder{}
			a := newCallerAuthorizer(t, rec)
			err := a.Authorize(methodCtx(tt.method), tt.p, tt.perm)
			if tt.denied {
				require.Error(t, err)
				assert.Equal(t, errorx.CodePermissionDenied, errorx.CodeOf(err))
			} else {
				require.NoError(t, err)
			}
			if tt.call == "" {
				assert.Empty(t, rec.snapshot(), "非服务主体不回调")
				return
			}
			assert.Equal(t, []string{tt.call}, rec.snapshot())
			if tt.denied {
				var e *errorx.Error
				require.ErrorAs(t, err, &e)
				assert.Equal(t, errorx.ReasonPermissionDenied, e.Reason())
				assert.Equal(t, tt.perm, e.Metadata()["permission"])
			}
		})
	}
}

func TestCallerAuthorizerSeries(t *testing.T) {
	t.Parallel()
	a := newCallerAuthorizer(t, &callRecorder{})
	var got []string
	for caller, method := range a.Series() {
		got = append(got, caller+" "+method)
	}
	assert.Equal(t, []string{
		"apigw " + methodResolve, "apigw " + methodCount,
		"device " + methodResolve, "device " + methodCount,
		"empty " + methodResolve, "empty " + methodCount,
		"unknown " + methodResolve, "unknown " + methodCount,
	}, got, "已登记调用方按名称排序，unknown 在最后")

	// 提前结束遍历。
	n := 0
	for range a.Series() {
		n++
		break
	}
	assert.Equal(t, 1, n)
}

func TestNewCallerAuthorizerValidation(t *testing.T) {
	t.Parallel()
	users := New(newFakeProvider())
	observe := func(string, string, string) {}
	methods := []string{methodResolve}
	tests := []struct {
		name    string
		users   *Authorizer
		callers map[string][]string
		methods []string
		observe CallObserver
	}{
		{name: "nil_users", callers: nil, methods: methods, observe: observe},
		{name: "nil_observer", users: users, methods: methods},
		{name: "no_methods", users: users, observe: observe},
		{name: "empty_caller", users: users, callers: map[string][]string{"": {"a:b:c"}}, methods: methods, observe: observe},
		{
			name: "reserved_caller", users: users, callers: map[string][]string{UnknownCaller: {"a:b:c"}},
			methods: methods, observe: observe,
		},
		{
			name: "bad_permission", users: users, callers: map[string][]string{"apigw": {"bad"}}, methods: methods,
			observe: observe,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := NewCallerAuthorizer(tt.users, tt.callers, tt.methods, tt.observe)
			require.Error(t, err)
		})
	}

	// 构造后修改入参不影响白名单。
	in := []string{methodResolve}
	a, err := NewCallerAuthorizer(users, nil, in, observe)
	require.NoError(t, err)
	in[0] = "changed"
	for _, method := range a.Series() {
		assert.Equal(t, methodResolve, method)
	}
}
