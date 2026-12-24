package service

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/grpc-ecosystem/grpc-gateway/v2/runtime"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/httpx"
	"github.com/linxin2429/Starling/services/apigw/internal/biz"
)

func TestDeadline(t *testing.T) {
	t.Parallel()
	var (
		got      *http.Request
		deadline time.Time
	)
	h := Deadline(5 * time.Second)(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		got = r
		var ok bool
		deadline, ok = r.Context().Deadline()
		require.True(t, ok)
	}))
	r := httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/api/v1/users", http.NoBody)
	r.Header.Set("Grpc-Timeout", "1n")
	r.Header.Set("X-Http-Method-Override", "DELETE")
	before := time.Now()
	h.ServeHTTP(httptest.NewRecorder(), r)
	require.NotNil(t, got)
	assert.Empty(t, got.Header.Get("Grpc-Timeout"))
	assert.Empty(t, got.Header.Get("X-Http-Method-Override"))
	assert.Equal(t, "1n", r.Header.Get("Grpc-Timeout"), "不修改调用方的请求头")
	assert.WithinDuration(t, before.Add(5*time.Second), deadline, time.Second)
}

func TestBackendDeadline(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		for _, tc := range []struct {
			template              string
			backend, parent, want time.Duration
		}{
			{"/api/v1/testing/echo", 5 * time.Second, 33 * time.Second, 5 * time.Second},
			{"/api/v1/testing/echo", 33 * time.Second, 2 * time.Second, 2 * time.Second},
			{"/api/v1/absent", 33 * time.Second, 33 * time.Second, 0},
			{"/api/v1/testing/echo", 0, 33 * time.Second, 0},
		} {
			ctx, cancel := context.WithTimeout(t.Context(), tc.parent)
			rec := httptest.NewRecorder()
			r := httptest.NewRequestWithContext(runtime.WithHTTPPathPattern(tc.template)(ctx), http.MethodPost, "/echo", nil)
			var called bool
			mw := BackendDeadline(echoRoutes(t), map[string]time.Duration{"t": tc.backend}, httpx.ErrorWriter{})
			mw(func(_ http.ResponseWriter, req *http.Request, _ map[string]string) {
				called = true
				dl, ok := req.Context().Deadline()
				require.True(t, ok)
				assert.Equal(t, tc.want, time.Until(dl))
				route, ok := req.Context().Value(matchedRouteKey{}).(biz.Route)
				require.True(t, ok)
				assert.Equal(t, tc.template, route.Template)
			})(rec, r, nil)
			cancel()
			assert.Equal(t, tc.want != 0, called, tc.template)
			if tc.want == 0 {
				assert.Equal(t, http.StatusInternalServerError, rec.Code)
				assert.Contains(t, rec.Body.String(), biz.ErrRouteMissing.Reason())
			}
		}
	})
}
