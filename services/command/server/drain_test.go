package server

import (
	"context"
	"errors"
	"net"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/app"
)

func TestReplyDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		running := make(chan (<-chan struct{}))
		stopped := make(chan struct{})
		replies := app.ComponentFunc("command-reply", func(ctx context.Context) error {
			running <- ctx.Done()
			<-ctx.Done()
			close(stopped)
			return nil
		})
		serveErr := errors.New("grpc stopped")
		rpc := app.ComponentFunc("grpc", func(ctx context.Context) error {
			consumerDone := <-running
			cancel()
			<-ctx.Done()
			// gRPC 已停接新请求。在途请求未完成时仍能收到应答。
			select {
			case <-consumerDone:
				return errors.New("应答消费早于 gRPC 停止")
			default:
				return serveErr
			}
		})
		require.ErrorIs(t, withReplies(rpc, replies).Run(ctx), serveErr)
		select {
		case <-stopped:
		default:
			t.Fatal("组件退出时仍未回收应答消费者")
		}
	})
}

type pendingListener struct {
	net.Listener
	closed bool
}

func (ln *pendingListener) Close() error {
	ln.closed = true
	return nil
}

func TestCancelBeforeSubscriptionsReady(t *testing.T) {
	startErr := errors.New("未能订阅应答")
	for _, tc := range []struct {
		name    string
		cancel  bool
		ready   bool
		failure error
	}{
		{name: "waiting", cancel: true},
		{name: "readyAndCanceled", cancel: true, ready: true},
		{name: "startupFailed", failure: startErr},
		{name: "unexpectedExit"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				subscription := make(chan struct{})
				if tc.ready {
					close(subscription)
					cancel()
				}
				w := wiring{subscriptions: []<-chan struct{}{subscription}}
				replies := app.ComponentFunc("command-reply", func(ctx context.Context) error {
					if tc.cancel {
						cancel()
						<-ctx.Done()
					}
					return tc.failure
				})
				ln := new(pendingListener)
				ready := make(chan struct{})
				err := withReplies(w.rpcComponent(ln, ready), replies).Run(ctx)
				switch {
				case tc.cancel:
					require.NoError(t, err)
				case tc.failure != nil:
					require.ErrorIs(t, err, startErr)
				default:
					require.ErrorContains(t, err, "提前退出")
				}
				require.True(t, ln.closed)
				select {
				case <-ready:
					t.Fatal("退出时不得开放尚未就绪的入口")
				default:
				}
			})
		})
	}
}
