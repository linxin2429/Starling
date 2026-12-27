package data

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/test/load/pipeline"
)

func fixture(t *testing.T) map[string]*samplePool {
	t.Helper()
	input := new(strings.Builder)
	products := []pipeline.Product{
		{Tenant: "a", ID: idgen.NewString(), Alias: "json16"},
		{Tenant: "b", ID: idgen.NewString(), Alias: "json16"},
		{Tenant: "a", ID: idgen.NewString(), Alias: "raw4"},
	}
	for _, product := range products {
		for range 101 {
			fmt.Fprintf(input, "{\"product_id\":%q,\"device_id\":%q,\"secret\":\"hidden\"}\n", product.ID, idgen.NewString())
		}
	}
	p, err := selectDevices(strings.NewReader(input.String()), products, pressureDevices)
	require.NoError(t, err)
	require.Len(t, p["a"].devices, pressureDevices)
	for _, bad := range []string{"", "{", `{"product_id":"` + products[0].ID + `"}`} {
		_, err = selectDevices(strings.NewReader(bad), products, pressureDevices)
		require.Error(t, err)
	}
	_, err = selectDevices(strings.NewReader(""), products[:1], 100)
	require.Error(t, err)
	products[2].Alias = "json16"
	_, err = selectDevices(strings.NewReader(""), products, 100)
	require.Error(t, err)
	return p
}

func TestPaths(t *testing.T) {
	t.Parallel()
	p := fixture(t)["a"]
	at := time.Unix(1800000000, 0).UTC()
	for _, kind := range []string{raw, aggregate, pressure} {
		u, err := url.Parse(p.path(kind, at, 0))
		require.NoError(t, err)
		params := u.Query()
		assert.Equal(t, utc(at), params.Get("endTime"))
		switch kind {
		case raw:
			assert.Equal(t, "100", params.Get("pageSize"))
			assert.Equal(t, utc(at.Add(-24*time.Hour)), params.Get("startTime"))
		case aggregate:
			assert.Equal(t, "3600s", params.Get("interval"))
			assert.Equal(t, utc(at.Add(-7*24*time.Hour)), params.Get("startTime"))
		case pressure:
			assert.Len(t, params["devices"], 100)
			assert.Len(t, params["propertyPaths"], 10)
			assert.Len(t, params["functions"], 10)
			assert.NotContains(t, u.String(), "hidden")
		}
	}
}

func TestQueryPhase(t *testing.T) {
	t.Parallel()
	pools := fixture(t)
	synctest.Test(t, func(t *testing.T) {
		clk := clock.Real()
		gw := stub(func(r *http.Request) (*http.Response, error) {
			select {
			case <-r.Context().Done():
				return nil, r.Context().Err()
			case <-clk.After(20 * time.Millisecond):
			}
			switch {
			case strings.HasSuffix(r.URL.Path, "latestProperties"):
				name := strings.TrimPrefix(r.URL.Path, "/api/v1/")
				return reply(200, fmt.Sprintf(`{"name":%q,"samples":[{"propertyId":"v1","ts":%d,"value":{"doubleValue":42}}]}`,
					name, clk.Now().UnixMilli()))
			case strings.HasSuffix(r.URL.Path, "propertyRecords"):
				return reply(200, fmt.Sprintf(`{"propertyRecords":[{"ts":%d,"values":{"v1":{"doubleValue":42}}}]}`, clk.Now().Add(-time.Second).UnixMilli()))
			default:
				if len(r.URL.Query()["devices"]) == 100 {
					if clk.Now().Second()%2 == 0 {
						return reply(504, `{"reason":"TIMEOUT"}`)
					}
					return reply(429, `{"reason":"RATE_LIMITED"}`)
				}
				return reply(200, fmt.Sprintf(`{"series":[{"device":%q,"propertyPath":"v1","aggregateFunction":"AGGREGATE_FUNCTION_AVG",`+
					`"windows":[{"ts":%d,"value":{"doubleValue":42}}]}]}`,
					r.URL.Query().Get("devices"), clk.Now().Add(-time.Second).Truncate(time.Hour).UnixMilli()))
			}
		})
		normal := reader{clk: clk, gateway: gw, pool: pools["b"], start: clk.Now().Add(-time.Minute)}
		heavy := reader{clk: clk, gateway: gw, pool: pools["a"]}
		rows, minutes, err := queryPhase(t.Context(), normal, heavy, clk.Now(), 2, 2)
		require.NoError(t, err)
		require.Len(t, rows, 3)
		for _, v := range rows.summarize() {
			assert.Equal(t, 480, v.Count)
			assert.Equal(t, 20.0, v.P99)
		}
		for _, slice := range minutes {
			assert.Equal(t, 240, slice.Requests)
			assert.Equal(t, 120, slice.Timeouts)
			assert.Equal(t, 120, slice.Limited)
		}
		normal.gateway = stub(func(*http.Request) (*http.Response, error) { return reply(200, "{}") })
		for _, k := range []string{latest, raw, aggregate, "invalid"} {
			require.Error(t, normal.read(t.Context(), k, 0))
		}
		heavy.gateway = stub(func(*http.Request) (*http.Response, error) { return reply(503, `{"reason":"UNAVAILABLE"}`) })
		require.ErrorContains(t, heavy.stress(t.Context(), 0, clk.Now(), clk.Now().Add(time.Second), minutes), "UNAVAILABLE")
		var s saturation
		require.ErrorIs(t, s.record(context.Canceled), context.Canceled)
		require.NoError(t, s.record(nil))
	})
}

func TestQueryRequiresCurrentValues(t *testing.T) {
	t.Parallel()
	pool := fixture(t)["b"]
	clk := clock.Real()
	start := clk.Now().UTC().Add(-3 * time.Minute)
	stale := start.Add(-2 * time.Hour).UnixMilli()
	now := start.Add(time.Second).UnixMilli()
	name := pool.devices[0]
	const sample = `{"name":%q,"samples":[{"propertyId":"v1","ts":%d,"value":{"doubleValue":42}}]}`
	const record = `{"propertyRecords":[{"ts":%d,"values":{"v1":{"doubleValue":42}}}]}`
	const series = `{"series":[{"device":%q,"propertyPath":"v1","aggregateFunction":"AGGREGATE_FUNCTION_AVG",` +
		`"windows":[{"ts":%d,"value":{"doubleValue":42}}]}]}`
	for _, tc := range []struct{ kind, response string }{
		{latest, fmt.Sprintf(sample, name+"/latestProperties", stale)},
		{latest, fmt.Sprintf(sample, "devices/other/latestProperties", now)},
		{raw, fmt.Sprintf(record, stale)},
		{raw, fmt.Sprintf(record, clk.Now().Add(time.Hour).UnixMilli())},
		{raw, `{"propertyRecords":[{}]}`},
		{aggregate, `{"series":[{}]}`},
		{aggregate, fmt.Sprintf(series, name, stale)},
		{aggregate, fmt.Sprintf(series, "devices/other", now)},
	} {
		gateway := stub(func(*http.Request) (*http.Response, error) { return reply(200, tc.response) })
		r := reader{clk: clk, gateway: gateway, pool: pool, start: start}
		require.Error(t, r.read(t.Context(), tc.kind, 0), tc.response)
	}
}
