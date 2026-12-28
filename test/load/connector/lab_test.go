//go:build e2e

package connector

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"
	"golang.org/x/time/rate"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/linxin2429/Starling/pkg/session"
	"github.com/linxin2429/Starling/test/load/pipeline"
)

const (
	baseline = "p2-baseline"
	small    = "p2-baseline-10k"
)

type lab struct {
	nodes   []Node
	devices []Device
	pool    *Pool
	rdb     *redis.Client
	data    pipeline.Fixture
	name    string
}

func prepare(t *testing.T, name string, count int) *lab {
	t.Helper()
	require.Equal(t, "load", os.Getenv("IOT_TEST_SUITE"), "需要通过 test/load/pipeline/environment.sh exec 运行")
	f, err := pipeline.Prepare(t.Context(), name)
	require.NoError(t, err)
	ds, err := Devices(f)
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(ds), count)
	nodes, err := Nodes()
	require.NoError(t, err)
	pool, err := NewPool()
	require.NoError(t, err)
	port, err := Port("IOT_VALKEY_PORT", 6379)
	require.NoError(t, err)
	db := redis.NewClient(&redis.Options{
		Addr: "127.0.0.1:" + port, Username: "connector",
		Password: os.Getenv("IOT_VALKEY_CONNECTOR_PASSWORD"), MaxRetries: -1,
	})
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	require.NoError(t, db.Ping(t.Context()).Err())
	l := &lab{nodes: nodes, devices: ds[:count], pool: pool, rdb: db, data: f, name: name}
	l.connections(t.Context(), t, 0, 0)
	return l
}

func (l *lab) connections(ctx context.Context, t *testing.T, want, except int) {
	t.Helper()
	require.Eventually(t, func() bool {
		var count float64
		for i, n := range l.nodes {
			if i+1 == except {
				continue
			}
			m, err := n.Metrics(ctx)
			if err != nil || m.Pending != 0 {
				return false
			}
			count += m.Connections
		}
		return count == float64(want)
	}, 45*time.Second, 250*time.Millisecond, "等待 %d 个已登记连接和空连接事件队列", want)
}

func (l *lab) lookup(ctx context.Context, d Device) (session.Session, error) {
	fields, err := l.rdb.HGetAll(ctx, session.Key(d.ProductKey, d.Name)).Result()
	if err != nil {
		return session.Session{}, err
	}
	return (session.DeviceKey{ProductKey: d.ProductKey, DeviceName: d.Name}).Decode(fields)
}

func parallel(ctx context.Context, count, workers int, rps float64, fn func(context.Context, int) error) error {
	group, ctx := errgroup.WithContext(ctx)
	group.SetLimit(workers)
	var limiter *rate.Limiter
	if rps > 0 {
		limiter = rate.NewLimiter(rate.Limit(rps), min(20, max(1, int(rps/100))))
	}
	for i := range count {
		if limiter != nil {
			if err := limiter.Wait(ctx); err != nil {
				return errors.Join(group.Wait(), err)
			}
		} else if ctx.Err() != nil {
			return errors.Join(group.Wait(), ctx.Err())
		}
		group.Go(func() error { return fn(ctx, i) })
	}
	return group.Wait()
}

func connect(ctx context.Context, l *lab, count int, selectNode func(i int) int, rps float64) ([]*Client, error) {
	clients := make([]*Client, count)
	err := parallel(ctx, count, 256, rps, func(ctx context.Context, i int) error {
		n := l.nodes[selectNode(i)]
		c, e := l.pool.Connect(ctx, n.Address, l.devices[i], i)
		clients[i] = c
		if e != nil {
			return fmt.Errorf("设备 %d 连接 %s: %w", i, n.Service, e)
		}
		return nil
	})
	if err != nil {
		closeAll(context.WithoutCancel(ctx), clients, true, 0)
	}
	return clients, err
}

func closeAll(ctx context.Context, clients []*Client, reset bool, rps float64) {
	_ = parallel(ctx, len(clients), 256, rps, func(ctx context.Context, i int) error {
		if clients[i] != nil {
			_ = clients[i].Close(ctx, reset)
			clients[i] = nil
		}
		return nil
	})
}

func wait(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func percentile(latency []time.Duration, n int) time.Duration {
	ordered := slices.Sorted(slices.Values(latency))
	return ordered[(len(ordered)*n+99)/100-1]
}

func (l *lab) monitorResolve(t *testing.T) func() {
	t.Helper()
	targets, err := pipeline.DeviceMetricTargets(t.Context(), l.name)
	require.NoError(t, err)
	clients := make([]*http.Client, len(targets))
	for i, s := range targets {
		clients[i], err = localClient(s)
		require.NoError(t, err)
	}
	read := func(ctx context.Context) (float64, error) {
		var calls float64
		for i, addr := range targets {
			m, err := scrape(ctx, clients[i], addr)
			if err != nil {
				return 0, err
			}
			calls += m.ResolveCalls
		}
		return calls, nil
	}
	ctx, cancel := context.WithCancel(t.Context())
	prev, err := read(ctx)
	require.NoError(t, err)
	start := prev
	var peak float64
	done := make(chan error, 1)
	go func() {
		at := time.Now()
		for wait(ctx, time.Second) == nil {
			cur, e := read(ctx)
			if e != nil && ctx.Err() == nil {
				done <- e
				return
			}
			if ctx.Err() != nil {
				break
			}
			now := time.Now()
			peak = max(peak, (cur-prev)/now.Sub(at).Seconds())
			at, prev = now, cur
		}
		done <- nil
	}()
	stop := sync.OnceFunc(func() {
		cancel()
		require.NoError(t, <-done)
		t.Logf("device 双副本回源总数 %.0f，逐秒采样峰值 %.1f 次/秒", prev-start, peak)
	})
	t.Cleanup(stop)
	return stop
}

type apiClient struct {
	address, token string
	client         *http.Client
}

func (l *lab) api(ctx context.Context, t *testing.T, tenant string) apiClient {
	t.Helper()
	token, err := pipeline.AdminToken(ctx, l.name, tenant)
	require.NoError(t, err)
	p, err := Port("IOT_APIGW_HTTP_PORT", 18082)
	require.NoError(t, err)
	address := "127.0.0.1:" + p
	client, err := localClient(address)
	require.NoError(t, err)
	return apiClient{address, token, client}
}

func (a apiClient) call(ctx context.Context, path string, in, out proto.Message) error {
	method := http.MethodGet
	var body []byte
	if in != nil {
		var err error
		body, err = protojson.Marshal(in)
		if err != nil {
			return err
		}
		method = http.MethodPost
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://"+a.address+"/api/v1/"+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+a.token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := a.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("%s %s HTTP %d", method, path, resp.StatusCode)
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if protojson.Unmarshal(data, out) != nil {
		return errors.New("无法解析北向响应")
	}
	return nil
}
