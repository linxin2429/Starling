package deviceclient

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/test/bufconn"

	devicev1 "github.com/linxin2429/Starling/api/gen/go/iot/device/v1"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/principal"
)

const (
	testTenant  = "0190f3c2-7a4b-7c3d-8e5f-0123456789ab"
	testProduct = "0190f3c2-7a4b-7c3d-8e5f-0000000000a1"
	testDevice  = "0190f3c2-7a4b-7c3d-8e5f-0000000000d1"
	otherDevice = "0190f3c2-7a4b-7c3d-8e5f-0000000000d2"
	testPK      = "product0001"
	testDN      = "device-a"
	testSecret  = "sensitive-test-content"
)

func authAt(revision int64) *devicev1.DeviceAuthContext {
	return &devicev1.DeviceAuthContext{
		TenantId: testTenant, ProductId: testProduct, DeviceId: testDevice, DeviceSecret: testSecret,
		Revision: revision, CredentialRevision: 1,
	}
}

func missingDevice() *errorx.Error {
	reason := devicev1.DeviceErrorReason_DEVICE_ERROR_REASON_DEVICE_NOT_FOUND
	return errorx.NotFound(reason.Reason(), testSecret).WithMetadata("bad", testSecret).WithCause(errors.New(testSecret))
}

type serviceToken struct{}

func (serviceToken) Token(context.Context) (string, error) { return "connector-service", nil }

type deviceServer struct {
	devicev1.UnimplementedInternalServiceServer
	t *testing.T
}

func (s *deviceServer) ResolveDeviceAuthContext(ctx context.Context, req *devicev1.ResolveDeviceAuthContextRequest,
) (*devicev1.DeviceAuthContext, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	assert.Equal(s.t, []string{"connector-service"}, md.Get(grpcx.HeaderPrincipal))
	assert.Equal(s.t, testPK, req.GetProductKey())
	until, ok := ctx.Deadline()
	assert.True(s.t, ok)
	assert.LessOrEqual(s.t, time.Until(until), time.Second+10*time.Millisecond)
	if req.GetDeviceName() != testDN {
		return nil, grpcx.ToStatus(missingDevice(), "device.iot", nil, nil).Err()
	}
	return authAt(7), nil
}

func TestDialAndResolve(t *testing.T) {
	t.Parallel()
	cfg := grpcx.DefaultClientConfig("passthrough:///device")
	_, err := Dial(cfg, nil)
	require.Error(t, err)
	_, err = Dial(grpcx.ClientConfig{}, serviceToken{})
	require.Error(t, err)

	ln := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	devicev1.RegisterInternalServiceServer(server, &deviceServer{t: t})
	done := make(chan error, 1)
	go func() { done <- server.Serve(ln) }()
	t.Cleanup(func() { server.Stop(); require.NoError(t, <-done) })
	c, err := Dial(cfg, serviceToken{}, grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
		return ln.DialContext(ctx)
	}))
	require.NoError(t, err)
	ctx := metadata.AppendToOutgoingContext(principal.WithToken(t.Context(), "user"), grpcx.HeaderPrincipal, "other-user")
	v, err := c.ResolveDeviceAuthContext(ctx, testPK, testDN)
	require.NoError(t, err)
	assert.Equal(t, int64(7), v.GetRevision())
	assert.Equal(t, testSecret, v.GetDeviceSecret())
	_, err = c.ResolveDeviceAuthContext(ctx, testPK, "missing")
	require.ErrorIs(t, err, missingDevice())
	assert.Equal(t, "device.iot", errorx.From(err).Domain())
	assert.Empty(t, errorx.From(err).Metadata())
	assert.NotContains(t, err.Error(), testSecret)
	require.NoError(t, c.Close(ctx))
	require.Error(t, c.Close(ctx))
}

func TestNoSecrets(t *testing.T) {
	t.Parallel()
	e := Entry{Context: authAt(1)}
	var logBytes bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBytes, nil))
	for _, err := range []error{missingDevice(), errors.New(testSecret), context.Canceled, context.DeadlineExceeded} {
		redacted := safeError(err)
		assert.NotContains(t, fmt.Sprintf("%+v %#v %v", e, e, redacted), testSecret)
		assert.Nil(t, errors.Unwrap(redacted))
		assert.Empty(t, errorx.From(redacted).Metadata())
		assert.Equal(t, errorx.CodeOf(err), errorx.CodeOf(redacted))
		logger.InfoContext(t.Context(), "设备认证", slog.Any("entry", e), slog.Any("error", redacted))
	}
	assert.Contains(t, logBytes.String(), "entry")
	assert.NotContains(t, logBytes.String(), testSecret)
}
