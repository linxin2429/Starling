package adapter

import (
	"bytes"
	"context"
	"encoding/base64"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/pkg/clock"
	biz "github.com/linxin2429/Starling/services/notify/internal/biz/dispatch"
)

type dialog struct {
	net.Conn
	replies io.Reader
	wire    bytes.Buffer
	before  func(*dialog)
	closed  bool
}

func (d *dialog) Close() error               { d.closed = true; return nil }
func (d *dialog) Read(p []byte) (int, error) { return d.replies.Read(p) }
func (d *dialog) Write(p []byte) (int, error) {
	if d.before != nil {
		d.before(d)
	}
	return d.wire.Write(p)
}

const (
	greeting       = "220 mail.example ESMTP\r\n250-server\r\n250-AUTH LOGIN PLAIN\r\n250 SIZE 102400\r\n"
	acceptEnvelope = "235 OK\r\n250 OK\r\n250 OK\r\n354 DATA WAITING\r\n"
)

func TestSMTPConfirmationPoint(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		reply  string
		want   biz.Result
		reason string
		body   bool
	}{
		{greeting + acceptEnvelope + "250 2.0.0 accepted\r\n", biz.Accepted, "", true},
		{greeting + acceptEnvelope, biz.Unknown, "TRANSPORT", true},
		{greeting + acceptEnvelope + "451 Try later\r\n", biz.Rejected, "TEMPORARY", true},
		{greeting + "535 denied\r\n", biz.Rejected, "IDENTITY", false},
		{greeting + "235 OK\r\n250 OK\r\n550 rejected\r\n", biz.Rejected, "REQUEST", false},
		{"220 welcome\r\n250 AUTH LOGIN\r\n", biz.NotSent, "IDENTITY", false},
		{"500 denied\r\n", biz.Rejected, "REQUEST", false},
		{"220 greeting\r\n521 no\r\n", biz.Rejected, "REQUEST", false},
		{"", biz.NotSent, "TRANSPORT", false},
	} {
		m := makeMaterial(biz.SMTP, biz.Send)
		d := &dialog{replies: strings.NewReader(tc.reply)}
		a := adapterFor(t, m, &fakeWire{openConn: d})
		o := a.Execute(t.Context(), m)
		require.True(t, d.closed)
		require.Equal(t, tc.want, o.Result, tc.reply)
		require.Equal(t, tc.reason, o.Evidence.Reason)
		wire := d.wire.String()
		require.Equal(t, tc.body, !o.StartedAt.IsZero())
		if tc.body {
			require.Equal(t, 1, strings.Count(wire, "RCPT TO:"))
			require.Contains(t, wire, "Message-ID: <"+m.AttemptID+"@"+m.Host+">")
			require.NotContains(t, wire, "Bcc")
			require.NotContains(t, wire, m.Endpoint.Password)
			require.Contains(t, wire, base64.StdEncoding.EncodeToString([]byte(m.Content.Text)))
			require.True(t, strings.HasSuffix(wire, "\r\n.\r\n"))
		} else {
			require.NotContains(t, wire, "Message-ID:")
		}
	}
}

func TestProbeAndExpiry(t *testing.T) {
	t.Parallel()
	for _, kind := range biz.Channels() {
		m := makeMaterial(kind, biz.Probe)
		d := &dialog{replies: strings.NewReader(greeting)}
		a := adapterFor(t, m, &fakeWire{openConn: d})
		o := a.Execute(t.Context(), m)
		require.Equal(t, biz.Connected, o.Result)
		require.Empty(t, o.StartedAt)
		if kind == biz.SMTP {
			require.Equal(t, "EHLO notify.invalid\r\n", d.wire.String())
		} else {
			require.Empty(t, d.wire.String())
		}
	}
	m := makeMaterial(biz.SMTP, biz.Send)
	d := &dialog{replies: strings.NewReader(greeting + acceptEnvelope)}
	a := adapterFor(t, m, &fakeWire{openConn: d})
	d.before = func(d *dialog) {
		if strings.Contains(d.wire.String(), "RCPT TO:") {
			a.clk.(*clock.Fake).Advance(time.Second)
		}
	}
	out := a.Execute(t.Context(), m)
	require.Equal(t, biz.NotSent, out.Result)
	require.Equal(t, "EXPIRED", out.Evidence.Reason)
	require.NotContains(t, d.wire.String(), "Message-ID:")
	a = adapterFor(t, m, &fakeWire{openErr: context.DeadlineExceeded})
	require.Equal(t, biz.NotSent, a.Execute(t.Context(), m).Result)
}
