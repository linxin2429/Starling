package server

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	egressv1 "github.com/linxin2429/Starling/api/gen/go/iot/iam/egress/v1"
	"github.com/linxin2429/Starling/pkg/authn"
	"github.com/linxin2429/Starling/pkg/clock"
	pkgconf "github.com/linxin2429/Starling/pkg/conf"
	"github.com/linxin2429/Starling/pkg/grpcx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/pkg/principal"
	"github.com/linxin2429/Starling/services/iam/conf"
)

func TestEgressBoundary(t *testing.T) {
	t.Parallel()
	key, err := authn.GenerateSigningKey()
	require.NoError(t, err)
	key.ID = "iamegressdev1"
	pub, err := authn.MarshalPublicKeyPEM(key.Public().Key)
	require.NoError(t, err)
	cfg, err := conf.LoadEgress("../../../configs/iam-egress.yaml", pkgconf.WithEnviron(func() []string {
		return []string{"IOT_IAM_UNITS=egress", "IOT_IAM_PRINCIPAL_TOKEN__KEYS__IAMEGRESSDEV1__PUBLIC_KEY=" + string(pub)}
	}))
	require.NoError(t, err)
	cfg.App.Telemetry.Enabled = false
	cfg.App.Shutdown.DrainDelay = 0
	cfg.App.Admin.Addr = "127.0.0.1:0"
	cfg.GRPC.Addr = "127.0.0.1:0"
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	h, err := newEgress(ctx, cfg)
	require.NoError(t, err)
	require.Nil(t, h.httpLn)
	done := make(chan error, 1)
	go func() { done <- h.Run(ctx) }()
	defer func() {
		cancel()
		require.NoError(t, <-done)
	}()
	conn, err := grpc.NewClient("passthrough:///"+h.GRPCAddr(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	defer conn.Close()
	keys, err := authn.NewKeySet(&key)
	require.NoError(t, err)
	client := egressv1.NewInternalServiceClient(conn)
	req := &egressv1.GetOidcMetadataRequest{TenantId: idgen.NewString(), ProviderId: idgen.NewString(), Issuer: "https://example.org"}
	for _, tc := range []struct {
		audience, caller string
		want             codes.Code
	}{
		{"iot-internal-iam-egress", "iam", codes.Unimplemented},
		{"iot-internal", "iam", codes.Unauthenticated},
		{"iot-internal-iam-egress", "device", codes.Unauthenticated},
	} {
		token := authn.DefaultPrincipalTokenConfig()
		token.Audience = tc.audience
		signer, err := authn.NewPrincipalTokenIssuer(token, keys, clock.Real(), idgen.V7{})
		require.NoError(t, err)
		value, _, err := signer.Issue(&principal.Principal{ID: tc.caller, Type: principal.TypeService})
		require.NoError(t, err)
		callCtx, stop := context.WithTimeout(ctx, 10*time.Second)
		_, err = client.GetOidcMetadata(metadata.AppendToOutgoingContext(callCtx, grpcx.HeaderPrincipal, value), req, grpc.WaitForReady(true))
		stop()
		require.Equal(t, tc.want, status.Code(err), "%v", err)
	}
}
