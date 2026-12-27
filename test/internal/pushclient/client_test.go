package pushclient

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/coder/websocket"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"

	pushv1 "github.com/linxin2429/Starling/api/gen/go/iot/push/v1"
	"github.com/linxin2429/Starling/pkg/clock"
)

const (
	property = pushv1.UpdateType_UPDATE_TYPE_PROPERTY
	status   = pushv1.UpdateType_UPDATE_TYPE_STATUS
	command  = pushv1.UpdateType_UPDATE_TYPE_COMMAND
	active   = `{"clientFrameId":"auth","session":{"state":"STATE_ACTIVE"}}`
	ack      = `{"clientFrameId":"s1","subscription":{"subscriptionId":"d","activeTypes":["UPDATE_TYPE_PROPERTY"],"deniedTypes":["UPDATE_TYPE_COMMAND"]}}`
	sample   = `{"property":{"device":"d","samples":[{"propertyId":"p","ts":"10"}]}}`
	baseline = `{"property":{"device":"d","samples":[{"propertyId":"p","ts":"9"}]}}`
	loss     = `{"dataLoss":{"types":["UPDATE_TYPE_PROPERTY"]}}`
	reauth   = `{"session":{"state":"STATE_REAUTHENTICATION_REQUIRED"}}`
)

func settings(t *testing.T) Client {
	t.Helper()
	return Client{
		Clock:         clock.Real(),
		Login:         NewLogin("first", func(context.Context) (string, error) { return "second", nil }),
		Subscriptions: []*pushv1.Subscription{{SubscriptionId: "d", Devices: []string{"devices/d"}, Types: []pushv1.UpdateType{property, status, command}}},
		State:         NewState(),
	}
}

func mustFrame(t *testing.T, raw string) *pushv1.ServerFrame {
	t.Helper()
	f, err := decode([]byte(raw))
	require.NoError(t, err)
	return f
}

func TestSSEStreamAndFailures(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.Header.Get("Authorization") != "Bearer ok" {
			w.Header().Set("Retry-After", "8")
			w.WriteHeader(429)
			_, _ = io.WriteString(w, `{"reason":"LIMIT"}`)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, ": heartbeat\n\nevent: session\ndata: "+active+"\n\n")
	}))
	defer ts.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	stream, err := OpenStream(ctx, ts.URL, nil, "ok", settings(t).Subscriptions...)
	require.NoError(t, err)
	defer stream.Close()
	f, err := stream.Read()
	require.NoError(t, err)
	require.NotNil(t, f.GetHeartbeat())
	f, err = stream.Read()
	require.NoError(t, err)
	require.NotNil(t, f.GetSession())
	_, err = stream.Read()
	require.ErrorIs(t, err, io.EOF)
	_, err = OpenStream(ctx, ts.URL, ts.Client(), "bad")
	require.EqualError(t, err, "push: 429 LIMIT")
	_, err = Dial(ctx, ts.URL, nil)
	failure, ok := errors.AsType[*Failure](err)
	require.True(t, ok)
	require.Equal(t, 8*time.Second, failure.RetryAfter)
}

func TestSSESharedShutdown(t *testing.T) {
	for _, reason := range []string{"SESSION_REVOKED", "TENANT_DISABLED"} {
		t.Run(reason, func(t *testing.T) {
			var refresh, accepted atomic.Int32
			gate := make(chan struct{})
			ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				idx := accepted.Add(1)
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, "data: "+active+"\n\ndata: "+ack+"\n\n")
				require.NoError(t, http.NewResponseController(w).Flush())
				if idx == 20 {
					close(gate)
				}
				if idx != 1 {
					<-r.Context().Done()
					return
				}
				select {
				case <-r.Context().Done():
					return
				case <-gate:
					_, _ = fmt.Fprintf(w, "data: {\"error\":{\"code\":401,\"reason\":%q,\"closing\":true}}\n\n", reason)
				}
			}))
			defer ts.Close()
			ctx, cancel := context.WithTimeout(t.Context(), 6*time.Second)
			defer cancel()
			session := NewLogin("first", func(context.Context) (string, error) {
				refresh.Add(1)
				return "unexpected", nil
			})
			results := make(chan error, 20)
			var readers sync.WaitGroup
			for range 20 {
				c := settings(t)
				c.Endpoints = []string{ts.URL}
				c.Login = session
				c.SSE = true
				readers.Go(func() { results <- c.Run(ctx) })
			}
			readers.Wait()
			close(results)
			for err := range results {
				require.ErrorContains(t, err, reason)
			}
			require.EqualValues(t, 0, refresh.Load())
			require.EqualValues(t, 20, accepted.Load())
		})
	}
}

func serveSocket(t *testing.T, fn func(*websocket.Conn, context.Context) error) string {
	t.Helper()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, nil)
		if err != nil {
			t.Errorf("升级 WebSocket: %v", err)
			return
		}
		defer c.CloseNow()
		if err := fn(c, r.Context()); err != nil {
			t.Errorf("WebSocket 服务端: %v", err)
		}
	}))
	t.Cleanup(ts.Close)
	return ts.URL
}

func readRequest(ctx context.Context, c *websocket.Conn, want string) error {
	kind, raw, err := c.Read(ctx)
	if err != nil {
		return err
	}
	var frame pushv1.ClientFrame
	if err := protojson.Unmarshal(raw, &frame); err != nil {
		return err
	}
	if kind != websocket.MessageText || !strings.Contains(string(raw), want) {
		return fmt.Errorf("未收到 %s", want)
	}
	return nil
}

func TestSocket(t *testing.T) {
	url := serveSocket(t, func(conn *websocket.Conn, ctx context.Context) error {
		if err := readRequest(ctx, conn, "unsubscribe"); err != nil {
			return err
		}
		return conn.Write(ctx, websocket.MessageBinary, []byte{1})
	})
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	ws, err := Dial(ctx, url, nil)
	require.NoError(t, err)
	defer ws.Close()
	require.NoError(t, ws.Unsubscribe(ctx, "u", "d"))
	_, err = ws.Read(ctx)
	require.ErrorContains(t, err, "文本帧")
}

func TestClientRetriesAuthenticationWithSameToken(t *testing.T) {
	endpoint := serveSocket(t, func(conn *websocket.Conn, ctx context.Context) error {
		dialog := []struct{ want, reply string }{
			{"first", active},
			{"subscribe", reauth},
			{"second", `{"clientFrameId":"auth","error":{"code":503,"reason":"UNAVAILABLE"}}`},
			{"second", `{"error":{"reason":"SESSION_REVOKED","code":401,"closing":true}}`},
		}
		for _, step := range dialog {
			if err := readRequest(ctx, conn, step.want); err != nil {
				return err
			}
			if err := conn.Write(ctx, websocket.MessageText, []byte(step.reply)); err != nil {
				return err
			}
		}
		return nil
	})
	c := settings(t)
	c.Endpoints = []string{endpoint}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.ErrorContains(t, c.Run(ctx), "SESSION_REVOKED")
	latest, err := c.Login.latest()
	require.ErrorContains(t, err, "SESSION_REVOKED")
	require.EqualValues(t, 1, latest.generation)
}

func TestClientRefreshAndMerge(t *testing.T) {
	updated := make(chan struct{})
	baselineReady := make(chan struct{})
	endpoint := serveSocket(t, func(conn *websocket.Conn, ctx context.Context) error {
		send := func(raw string) error { return conn.Write(ctx, websocket.MessageText, []byte(raw)) }
		if err := readRequest(ctx, conn, "first"); err != nil {
			return err
		}
		if err := send(active); err != nil {
			return err
		}
		if err := readRequest(ctx, conn, "subscribe"); err != nil {
			return err
		}
		for _, raw := range []string{ack, sample, reauth} {
			if err := send(raw); err != nil {
				return err
			}
		}
		if err := readRequest(ctx, conn, "second"); err != nil {
			return err
		}
		if err := send(active); err != nil {
			return err
		}
		select {
		case <-baselineReady:
		case <-ctx.Done():
			return ctx.Err()
		}
		return send(`{"error":{"reason":"SESSION_REVOKED","code":401,"closing":true}}`)
	})
	c := settings(t)
	c.Endpoints = []string{endpoint, "http://127.0.0.1:1"}
	var missing, readTypes []pushv1.UpdateType
	c.OnStatus = func(_ *pushv1.SubscriptionStatus, unsupported []pushv1.UpdateType) { missing = unsupported }
	c.OnFrame = func(f *pushv1.ServerFrame) {
		if f.GetProperty() != nil {
			close(updated)
		}
	}
	base := mustFrame(t, baseline)
	c.Baseline = func(ctx context.Context, _ *pushv1.Subscription, types []pushv1.UpdateType) ([]*pushv1.ServerFrame, error) {
		readTypes = types
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-updated:
			return []*pushv1.ServerFrame{base}, nil
		}
	}
	c.OnBaseline = func(error) { close(baselineReady) }
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	err := c.Run(ctx)
	require.ErrorContains(t, err, "SESSION_REVOKED")
	require.Equal(t, []pushv1.UpdateType{status}, missing)
	require.ElementsMatch(t, []pushv1.UpdateType{property, status}, readTypes)
	require.EqualValues(t, 10, c.State.Properties["d"]["p"].GetTs())
}

func TestAttemptDeadlines(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := settings(t)
		c.Baseline = func(context.Context, *pushv1.Subscription, []pushv1.UpdateType) ([]*pushv1.ServerFrame, error) {
			return nil, nil
		}
		a := newAttempt(&c, token{}, new(backoff))
		start := a.Clock.Now()
		a.last = start
		a.recheck = start.Add(5 * time.Minute)
		a.pending["s1"] = request{sent: start, sub: c.Subscriptions[0]}
		require.Equal(t, start.Add(20*time.Second), a.nextDeadline())
		<-a.Clock.After(20 * time.Second)
		require.ErrorContains(t, a.onTimer(t.Context()), "应答")
		a.last = a.Clock.Now()
		require.NoError(t, a.onTimer(t.Context()))
		<-a.Clock.After(70 * time.Second)
		a.last = a.Clock.Now()
		require.ErrorContains(t, a.onTimer(t.Context()), "应答")
		require.NoError(t, a.onFrame(t.Context(), mustFrame(t, ack)))
		require.Len(t, a.queued, 1)
		clear(a.queued)
		for range 2 {
			require.NoError(t, a.onFrame(t.Context(), mustFrame(t, loss)))
		}
		require.Len(t, a.lossTypes, 1)
		<-a.Clock.After(5 * time.Second)
		require.NoError(t, a.onTimer(t.Context()))
		require.Equal(t, []pushv1.UpdateType{property}, a.queued["d"].types)
		<-a.Clock.After(5 * time.Minute)
		require.ErrorContains(t, a.onTimer(t.Context()), "空闲")
		a.last = a.Clock.Now()
		require.NoError(t, a.onTimer(t.Context()))
		require.ElementsMatch(t, []pushv1.UpdateType{property, status}, a.queued["d"].types)
	})
}

func TestRetriesAndBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := settings(t)
		c.SSE = true
		a := newAttempt(&c, token{}, new(backoff))
		ctx := t.Context()
		f := &Failure{Code: 503, Reason: "FUTURE", RetryAfter: 5 * time.Second}
		retry := new(backoff)
		start := c.Clock.Now()
		require.NoError(t, a.restart(ctx, f, retry))
		require.Equal(t, 5*time.Second, c.Clock.Since(start))
		for range 10 {
			require.LessOrEqual(t, retry.next(), 30*time.Second)
		}
		require.NoError(t, a.restart(ctx, &Failure{Code: 401}, retry))
		require.Equal(t, "second", a.sent.access)
		require.NoError(t, a.restart(ctx, &Failure{Code: 401}, retry))
		require.EqualValues(t, 2, a.sent.generation)
		require.NoError(t, a.restart(ctx, errRotated, retry))
		require.Error(t, a.restart(ctx, websocket.CloseError{Code: 1003}, retry))
		require.Error(t, a.restart(ctx, &Failure{Code: 403}, retry))
		require.NoError(t, a.restart(ctx, io.EOF, retry))
		a.SSE = false
		r := request{sent: c.Clock.Now(), sub: c.Subscriptions[0]}
		for range 2 {
			require.NoError(t, a.onFailure(ctx, r, f))
			require.Equal(t, c.Clock.Now().Add(5*time.Second), a.retries["d"])
		}
		require.ErrorIs(t, a.onFailure(ctx, r, f), f)
		require.NoError(t, a.onFailure(ctx, request{sent: c.Clock.Now()}, f))
		require.Equal(t, c.Clock.Now().Add(5*time.Second), a.retryAuthAt)
		require.True(t, a.renewAt.IsZero())
		mismatch := &Failure{Code: 400, Reason: "PUSH_SESSION_MISMATCH"}
		require.ErrorIs(t, a.onFailure(ctx, r, mismatch), mismatch)
		require.NoError(t, a.restart(ctx, mismatch, retry))
		require.Error(t, a.onFailure(ctx, r, &Failure{Code: 400}))
		require.Error(t, a.restart(ctx, &Failure{Reason: "TENANT_DISABLED"}, retry))
	})
}
