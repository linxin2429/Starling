//go:build integration

package server

import (
	"context"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/jwt/v2"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nkeys"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcnats "github.com/testcontainers/testcontainers-go/modules/nats"

	"github.com/linxin2429/Starling/pkg/app"
	"github.com/linxin2429/Starling/pkg/mq"
	"github.com/linxin2429/Starling/pkg/testutil"
	"github.com/linxin2429/Starling/services/connector/conf"
)

func operatorConfiguration(t *testing.T, c conf.NATSSigning, signer nkeys.KeyPair) string {
	t.Helper()
	op, err := nkeys.CreateOperator()
	require.NoError(t, err)
	defer op.Wipe()
	operator, err := op.PublicKey()
	require.NoError(t, err)
	system, err := nkeys.CreateAccount()
	require.NoError(t, err)
	defer system.Wipe()
	sys, err := system.PublicKey()
	require.NoError(t, err)
	sysToken, err := jwt.NewAccountClaims(sys).Encode(op)
	require.NoError(t, err)
	claims := jwt.NewOperatorClaims(operator)
	claims.SystemAccount = sys
	token, err := claims.Encode(op)
	require.NoError(t, err)

	account := jwt.NewAccountClaims(c.Account)
	account.Limits.JetStreamLimits = jwt.JetStreamLimits{
		MemoryStorage: 16 << 20, DiskStorage: 16 << 20, Streams: 2, Consumer: 2,
	}
	scope := jwt.NewUserScope()
	scope.Key, err = signer.PublicKey()
	require.NoError(t, err)
	scope.Template.Pub.Allow.Add("$JS.API.INFO", "iot.down.*", "audit.connector.>")
	scope.Template.Sub.Allow.Add("_INBOX.>", "iot.down.{{name()}}", "iot.node.{{name()}}.ctl")
	account.SigningKeys.AddScopedSigner(scope)
	userToken, err := account.Encode(op)
	require.NoError(t, err)
	return fmt.Sprintf("operator: %s\nsystem_account: %s\nresolver: MEM\nresolver_preload: {%s: %s, %s: %s}\n",
		token, sys, sys, sysToken, c.Account, userToken)
}

func connectNode(t *testing.T, config *conf.Config, name string) *mq.Conn {
	t.Helper()
	ctx := t.Context()
	a, err := app.New(ctx, config.App, app.WithoutDefaultLogger(), app.WithLogWriter(io.Discard))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, a.Close(context.Background())) })
	c, err := connect(ctx, a, name, config)
	require.NoError(t, err)
	a.OnStop("nats", c.Close)
	return c
}

func TestScopedNodeIdentity(t *testing.T) {
	cfg := serviceConfig(t)
	material, _, signer := signing(t)
	cfg.NATSSigning = material
	cfg.NATS.Password = ""
	serverConfig := operatorConfiguration(t, material, signer)
	ctx := t.Context()
	ctr, err := tcnats.Run(ctx, testutil.NATSImage, testcontainers.WithCmd("-js"), testutil.NATSReady(),
		tcnats.WithConfigFile(strings.NewReader(serverConfig)))
	require.NoError(t, err)
	testcontainers.CleanupContainer(t, ctr)
	addr, err := ctr.ConnectionString(ctx)
	require.NoError(t, err)
	cfg.NATS.Servers = []string{addr}
	a, b := connectNode(t, &cfg, "node-a"), connectNode(t, &cfg, "node-b")
	confirm := a.SubscriptionBarrier()
	own, err := a.NATS().SubscribeSync(mq.DownSubject("node-a"))
	require.NoError(t, err)
	_, err = a.NATS().SubscribeSync(mq.NodeControlSubject("node-a"))
	require.NoError(t, err)
	require.NoError(t, confirm(ctx))
	require.NoError(t, b.NATS().Publish(own.Subject, []byte("message")))
	msg, err := own.NextMsg(3 * time.Second)
	require.NoError(t, err)
	require.Equal(t, "message", string(msg.Data))
	for _, subject := range []string{mq.DownSubject("node-b"), mq.NodeControlSubject("node-b")} {
		barrier := a.SubscriptionBarrier()
		_, err := a.NATS().SubscribeSync(subject)
		require.NoError(t, err)
		require.ErrorIs(t, barrier(ctx), nats.ErrPermissionViolation)
	}
}
