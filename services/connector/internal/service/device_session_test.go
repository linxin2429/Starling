package service

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	connectorv1 "github.com/linxin2429/Starling/api/gen/go/iot/connector/v1"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/errorx"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/biz/admin"
)

func TestConnectorMessages(t *testing.T) {
	t.Parallel()
	c := errorx.NewCatalog()
	RegisterMessages(c)
	e := admin.ErrDeviceSessionNotFound
	expected := connectorv1.ConnectorErrorReason_CONNECTOR_ERROR_REASON_DEVICE_SESSION_NOT_FOUND
	assert.Len(t, connectorv1.ConnectorErrorReason_name, 2)
	assert.Equal(t, expected.Reason(), e.Reason())
	assert.Equal(t, expected.Code(), int32(e.Code()))
	assert.ElementsMatch(t, []string{errorx.LangZhCN, errorx.LangEnUS}, c.Languages())
	assert.Equal(t, e.Message(), c.Localize(e, errorx.LangZhCN))
	assert.Equal(t, "Device session not found", c.Localize(e, errorx.LangEnUS))
}

type sessionPorts struct {
	snapshot                            admin.Session
	resolveErr, errorAfter, errorRecord error
	request                             admin.Request
}

func (p *sessionPorts) Resolve(_ context.Context, id uuid.UUID) (biz.Device, error) {
	return biz.Device{TenantID: p.snapshot.TenantID, DeviceID: id}, p.resolveErr
}

func (p *sessionPorts) Lookup(context.Context, biz.Device) (admin.Session, error) {
	return p.snapshot, nil
}
func (*sessionPorts) Alive(context.Context, string) (bool, error) { return true, nil }

func (p *sessionPorts) Start(_ context.Context, r admin.Request) (*admin.Result, error) {
	p.request = r
	return nil, nil
}

func (p *sessionPorts) Finish(context.Context, admin.Request, *admin.Result) error {
	return p.errorRecord
}
func (*sessionPorts) Requested(context.Context, admin.Session) error           { return nil }
func (p *sessionPorts) Completed(context.Context, admin.Session, string) error { return p.errorAfter }
func (*sessionPorts) Send(context.Context, string, biz.Control) biz.Outcome    { return biz.Done }

func TestSessionMethods(t *testing.T) {
	t.Parallel()
	var output bytes.Buffer
	snap := admin.Session{
		TenantID: idgen.New(), DeviceID: idgen.New(), ProductKey: "product01", DeviceName: "dev-01",
		Node: "node-1", ConnectionID: "conn-1", MQTTVersion: "5", Epoch: 2, ConnectTime: time.UnixMilli(42).UTC(),
	}
	p := &sessionPorts{snapshot: snap, errorAfter: errors.New("同步审计失败"), errorRecord: errors.New("结果写入失败")}
	svc := DeviceSession{Logger: slog.New(slog.NewJSONHandler(&output, nil)), UseCase: &admin.UseCase{
		Targets: p, Registry: p, Requests: p, Control: p, Audit: p, Clock: clock.Real(),
	}}
	ctx := t.Context()
	name := "deviceSessions/" + snap.DeviceID.String()
	read := &connectorv1.GetDeviceSessionRequest{Name: name}
	got, err := svc.GetDeviceSession(ctx, read)
	require.NoError(t, err)
	assert.Equal(t, name, got.GetName())
	assert.Equal(t, "devices/"+snap.DeviceID.String(), got.GetDevice())
	assert.Equal(t, snap.ProductKey, got.GetProductKey())
	assert.Equal(t, snap.DeviceName, got.GetDeviceName())
	assert.Equal(t, snap.Node, got.GetNode())
	assert.Equal(t, snap.Epoch, got.GetEpoch())
	assert.Equal(t, snap.ConnectionID, got.GetConnectionId())
	assert.Equal(t, snap.MQTTVersion, got.GetMqttVersion())
	assert.Equal(t, snap.ConnectTime, got.GetConnectTime().AsTime())
	reqID := uuid.New()
	disconnect := &connectorv1.DisconnectDeviceSessionRequest{Name: name, RequestId: strings.ToUpper(reqID.String())}
	resp, err := svc.DisconnectDeviceSession(ctx, disconnect)
	require.NoError(t, err)
	assert.Equal(t, got.GetEpoch(), resp.GetDeviceSession().GetEpoch())
	assert.Equal(t, reqID, p.request.RequestID)
	assert.Equal(t, snap.DeviceID, p.request.DeviceID)
	assert.Contains(t, output.String(), "同步审计失败")
	assert.Contains(t, output.String(), "结果写入失败")
	assert.Contains(t, output.String(), name)
	for _, bad := range []string{"bad", idgen.New().String(), uuid.Nil.String()} {
		disconnect.RequestId = bad
		_, err = svc.DisconnectDeviceSession(ctx, disconnect)
		require.Error(t, err)
		assert.Contains(t, errorx.From(err).Metadata(), "field.request_id")
	}
	disconnect.RequestId = ""
	for _, n := range []string{name, "deviceSessions/" + uuid.Nil.String(), "other/bad"} {
		p.resolveErr = admin.ErrDeviceSessionNotFound
		disconnect.Name, read.Name = n, n
		_, err = svc.GetDeviceSession(ctx, read)
		require.ErrorIs(t, err, admin.ErrDeviceSessionNotFound)
		assert.Equal(t, n, errorx.From(err).Metadata()["device_session"])
		_, err = svc.DisconnectDeviceSession(ctx, disconnect)
		require.ErrorIs(t, err, admin.ErrDeviceSessionNotFound)
		assert.Equal(t, n, errorx.From(err).Metadata()["device_session"])
	}
	p.resolveErr = admin.ErrUnavailable
	read.Name = name
	_, err = svc.GetDeviceSession(ctx, read)
	require.ErrorIs(t, err, admin.ErrUnavailable)
}
