package data

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/tdx"
)

type localCalls func(*http.Request) (*http.Response, error)

func (f localCalls) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func stub(f localCalls) endpoint {
	return endpoint{client: &http.Client{Transport: f}, base: "http://127.0.0.1"}
}

func reply(status int, body string) (*http.Response, error) {
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}, nil
}

func TestEndpoints(t *testing.T) {
	key := "IOT_LOAD_TEST_PORT"
	for _, invalid := range []string{"0", "65536", "invalid", "-1", "99/path"} {
		t.Setenv(key, invalid)
		_, err := local(key, 1212)
		require.Error(t, err)
	}
	for _, port := range []string{"", "4422"} {
		t.Setenv(key, port)
		e, err := local(key, 4422)
		require.NoError(t, err)
		assert.Equal(t, "http://127.0.0.1:4422", e.base)
		require.ErrorIs(t, e.client.CheckRedirect(nil, nil), http.ErrUseLastResponse)
	}
}

func TestColumnShape(t *testing.T) {
	t.Parallel()
	for _, invalid := range []string{
		`{}`, `{"code":6}`, `{"code":0,"data":[[]]}`,
		`{"code":0,"data":[["c_label",0]]}`, `{"code":0,"data":[["c_label",1.5]]}`,
		`{"code":0,"data":[["a",4]]}`,
	} {
		_, err := decodeShape([]byte(invalid))
		require.Error(t, err)
	}
	e := stub(func(r *http.Request) (*http.Response, error) {
		user, pwd, ok := r.BasicAuth()
		assert.True(t, ok)
		assert.Equal(t, tdx.ReaderAccount, user)
		assert.Equal(t, "reader", pwd)
		b, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		assert.Contains(t, string(b), "table_name = 'prop_example'")
		assert.Contains(t, string(b), " LIMIT 2")
		return reply(200, `{"code":0,"data":[["c_voltage",8],["c_label",258]]}`)
	})
	got, err := e.columns(t.Context(), "iot_d30", "prop_example", "reader")
	require.NoError(t, err)
	assert.Equal(t, shape{Added: true, Width: 256}, got)
	_, err = e.columns(t.Context(), "iot_trace", "prop_example", "reader")
	require.Error(t, err)
	_, err = e.columns(t.Context(), "iot_d30", "prop_';", "reader")
	require.Error(t, err)
}

func TestEvolution(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		clk := clock.Real()
		id := idgen.NewString()
		version, drafts, checks := 0, 0, 0
		gw := stub(func(r *http.Request) (*http.Response, error) {
			assert.Equal(t, "Bearer admin", r.Header.Get("Authorization"))
			switch {
			case r.URL.Path == "/api/v1/products":
				return reply(200, `{"name":"products/`+id+`"}`)
			case r.Method == http.MethodPatch:
				drafts++
				if drafts == 1 {
					return reply(429, `{"reason":"RATE_LIMITED"}`)
				}
				b, err := io.ReadAll(r.Body)
				assert.NoError(t, err)
				assert.Equal(t, drafts > 2, strings.Contains(string(b), "voltage"))
				return reply(200, `{"etag":"e"}`)
			default:
				version++
				return reply(200, fmt.Sprintf(`{"version":"%d","createTime":%q}`, version, utc(clk.Now())))
			}
		})
		td := stub(func(*http.Request) (*http.Response, error) {
			checks++
			if checks%2 == 1 {
				return reply(200, `{"code":0,"data":[]}`)
			}
			switch version {
			case 1:
				return reply(200, `{"code":0,"data":[["c_label",18]]}`)
			case 2:
				return reply(200, `{"code":0,"data":[["c_label",18],["c_voltage",8]]}`)
			default:
				return reply(200, `{"code":0,"data":[["c_label",258],["c_voltage",8]]}`)
			}
		})
		p := publisher{
			clk: clk, gateway: gw, adapter: td, database: "iot_d90", password: "reader",
			login: func(context.Context) (string, error) { return "admin", nil },
		}
		data, err := p.evolve(t.Context(), 1)
		require.NoError(t, err)
		assert.Equal(t, 4, drafts)
		assert.Equal(t, 6, checks)
		for _, stage := range []string{createdTable, addedColumn, widerText} {
			assert.Equal(t, []time.Duration{100 * time.Millisecond}, data[stage])
		}
		p.gateway = stub(func(*http.Request) (*http.Response, error) { return reply(400, "bad") })
		_, err = p.evolve(t.Context(), 1)
		require.ErrorContains(t, err, "INVALID_RESPONSE")
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		require.ErrorIs(t, waitUntil(ctx, clk, clk.Now().Add(time.Minute)), context.Canceled)
		p.login = func(context.Context) (string, error) { return "", errors.New("登录失败") }
		_, err = p.evolve(t.Context(), 1)
		require.ErrorContains(t, err, "登录失败")
	})
}
