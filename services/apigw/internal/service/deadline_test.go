package service

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
