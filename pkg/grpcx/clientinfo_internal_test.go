package grpcx

import (
	"context"
	"net"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"

	"github.com/dengxinlin/iot-platform/pkg/principal"
)

func TestResolveClientInfoPeer(t *testing.T) {
	t.Parallel()
	withPeer := func(addr net.Addr) context.Context {
		return peer.NewContext(context.Background(), &peer.Peer{Addr: addr})
	}
	md := metadata.Pairs(HeaderClientIP, "203.0.113.7", "x-forwarded-for", "198.51.100.1")
	gw := &principal.Principal{Type: principal.TypeService, ID: "apigw", IssuedBy: "apigw"}

	ci := resolveClientInfo(withPeer(&net.TCPAddr{IP: net.ParseIP("10.0.0.8"), Port: 5000}), md, nil, nil)
	assert.Equal(t, ClientInfo{IP: "10.0.0.8"}, ci, "不可信时取对端地址，不读 XFF")

	ci = resolveClientInfo(withPeer(&net.TCPAddr{IP: net.ParseIP("::ffff:127.0.0.1"), Port: 1}), md,
		&principal.Principal{IssuedBy: "device"}, DefaultTrustedClientInfoIssuers)
	assert.Equal(t, ClientInfo{IP: "127.0.0.1"}, ci, "非可信签发方")

	ci = resolveClientInfo(withPeer(&net.TCPAddr{IP: net.ParseIP("10.0.0.8"), Port: 5000}),
		metadata.Pairs(HeaderClientIP, "203.0.113.7", HeaderUserAgent, strings.Repeat("a", 300)), gw,
		DefaultTrustedClientInfoIssuers)
	assert.Equal(t, "203.0.113.7", ci.IP)
	assert.Len(t, ci.UserAgent, maxUserAgentLen, "User-Agent 截断")
	assert.True(t, ci.Trusted)

	assert.Empty(t, peerIP(context.Background()), "无对端信息")
	assert.Empty(t, peerIP(withPeer(&net.UnixAddr{Name: "/run/x.sock", Net: "unix"})), "非 IP 对端")
	assert.Equal(t, "10.0.0.9", peerIP(withPeer(fakeAddr("10.0.0.9"))), "无端口的地址")
	assert.Nil(t, outgoingClientInfo(WithClientInfo(context.Background(), ClientInfo{IP: "10.0.0.8"})),
		"不可信的客户端信息不透传")
	assert.Equal(t, []string{HeaderClientIP, "10.0.0.8"},
		outgoingClientInfo(WithClientInfo(context.Background(), ClientInfo{IP: "10.0.0.8", Trusted: true})))
}

type fakeAddr string

func (a fakeAddr) Network() string { return "tcp" }
func (a fakeAddr) String() string  { return string(a) }
