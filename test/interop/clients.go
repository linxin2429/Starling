//go:build integration || e2e

package interop

import (
	"bufio"
	"context"
	"encoding/json/v2"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sync"
	"testing"

	"github.com/eclipse/paho.golang/paho"
	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/stretchr/testify/require"
)

func receive(ctx context.Context, t *testing.T, valid <-chan bool) func() {
	return func() {
		t.Helper()
		select {
		case ok := <-valid:
			require.True(t, ok, "下行 QoS、主题或载荷不匹配")
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
}

func connect311(ctx context.Context, t *testing.T, addr string, d Device) client {
	t.Helper()
	valid := make(chan bool, 1)
	opts := mqtt.NewClientOptions().AddBroker("tcp://" + addr).SetProtocolVersion(4).
		SetClientID(d.ID).SetUsername(d.ID).SetPassword(d.Password).
		SetCleanSession(true).SetAutoReconnect(false).SetConnectTimeout(packetTimeout)
	c := mqtt.NewClient(opts)
	wait := func(token mqtt.Token) {
		t.Helper()
		require.True(t, token.WaitTimeout(packetTimeout))
		require.NoError(t, token.Error())
	}
	wait(c.Connect())
	stop := sync.OnceFunc(func() { c.Disconnect(1000) })
	t.Cleanup(stop)
	wait(c.Subscribe(d.Topic, 1, func(_ mqtt.Client, m mqtt.Message) {
		select {
		case valid <- m.Qos() == 1 && m.Topic() == d.Topic && string(m.Payload()) == request:
		case <-ctx.Done():
		}
	}))
	return client{
		receive:    receive(ctx, t, valid),
		publish:    func(qos byte) { wait(c.Publish(d.Topic, qos, false, response)) },
		disconnect: stop,
	}
}

func connect5(ctx context.Context, t *testing.T, addr string, d Device) client {
	t.Helper()
	valid := make(chan bool, 1)
	c := paho.NewClient(paho.ClientConfig{
		Conn: dialLoopback(ctx, t, addr), PacketTimeout: packetTimeout,
		OnPublishReceived: []func(paho.PublishReceived) (bool, error){func(p paho.PublishReceived) (bool, error) {
			m := p.Packet
			select {
			case valid <- m.QoS == 1 && m.Topic == d.Topic && string(m.Payload) == request:
			case <-ctx.Done():
			}
			return true, nil
		}},
	})
	ack, err := c.Connect(ctx, &paho.Connect{
		ClientID: d.ID, UsernameFlag: true, Username: d.ID, PasswordFlag: true, Password: []byte(d.Password),
		CleanStart: true, KeepAlive: 60,
	})
	require.NoError(t, err)
	require.Zero(t, ack.ReasonCode)
	sub, err := c.Subscribe(ctx, &paho.Subscribe{Subscriptions: []paho.SubscribeOptions{{Topic: d.Topic, QoS: 1}}})
	require.NoError(t, err)
	require.Equal(t, []byte{1}, sub.Reasons)
	return client{
		receive: receive(ctx, t, valid),
		publish: func(qos byte) {
			ack, err := c.Publish(ctx, &paho.Publish{Topic: d.Topic, QoS: qos, Payload: []byte(response)})
			require.NoError(t, err)
			if qos > 0 {
				require.Less(t, ack.ReasonCode, byte(0x80))
			}
		},
		disconnect: func() { require.NoError(t, c.Disconnect(&paho.Disconnect{})) },
	}
}

// 固定官方 Embedded C 1.1.0 源码与模块校验和。使用上游 Linux 平台实现及 MQTTPacket，
// 仅将临时客户端编译到当前测试目录，避免引入 cgo 依赖或分发第三方二进制。
func compileEmbedded(t *testing.T) string {
	t.Helper()
	const module = "github.com/eclipse-paho/paho.mqtt.embedded-c@v1.1.0"
	const sum = "h1:5CnUO3oRzojcpXezQ8pHRnoNmHtMSb93SqxnbzTMXTk="
	dir := t.TempDir()
	download := exec.CommandContext(t.Context(), "go", "mod", "download", "-json", module)
	download.Dir = dir
	download.Env = append(os.Environ(), "GOWORK=off", "GOFLAGS=")
	out, err := download.Output()
	require.NoError(t, err, "%s", out)
	var src struct{ Dir, Sum string }
	require.NoError(t, json.Unmarshal(out, &src))
	require.Equal(t, sum, src.Sum)
	header := filepath.Join(src.Dir, "MQTTClient-C", "src")
	linux := filepath.Join(header, "linux")
	packets := filepath.Join(src.Dir, "MQTTPacket", "src")
	files, err := filepath.Glob(filepath.Join(packets, "*.c"))
	require.NoError(t, err)
	_, here, _, ok := runtime.Caller(0)
	require.True(t, ok)
	binary := filepath.Join(dir, "embedded")
	args := make([]string, 0, 10+len(files))
	args = append(args,
		"-std=gnu11", "-DMQTTCLIENT_PLATFORM_HEADER=MQTTLinux.h", "-DMQTTCLIENT_QOS2=1",
		"-I"+header, "-I"+linux, "-I"+packets, "-o", binary,
		filepath.Join(filepath.Dir(here), "testdata", "embedded.c"),
		filepath.Join(linux, "MQTTLinux.c"),
	)
	//nolint:gosec // 固定 cc、仓库测试驱动与已核对版本及校验和的上游文件。
	cmd := exec.CommandContext(t.Context(), "cc", append(args, files...)...)
	cmd.Dir = dir
	out, err = cmd.CombinedOutput()
	require.NoError(t, err, "%s", out)
	return binary
}

func connectEmbedded(ctx context.Context, t *testing.T, binary, addr string, d Device) client {
	t.Helper()
	_, port, err := net.SplitHostPort(addr)
	require.NoError(t, err)
	cmd := exec.CommandContext(ctx, binary)
	input, err := cmd.StdinPipe()
	require.NoError(t, err)
	output, err := cmd.StdoutPipe()
	require.NoError(t, err)
	require.NoError(t, cmd.Start())
	wait := sync.OnceValue(cmd.Wait)
	t.Cleanup(func() { _ = input.Close(); _ = wait() })
	_, err = fmt.Fprintln(input, port, d.ID, d.Password, d.Topic)
	require.NoError(t, err)
	scanner := bufio.NewScanner(output)
	check := func(want string) {
		t.Helper()
		if !scanner.Scan() {
			t.Fatalf("等待 Embedded C %q: %v, %v", want, scanner.Err(), wait())
		}
		require.Equal(t, want, scanner.Text())
	}
	check("ready")
	return client{
		receive: func() { check("received") },
		publish: func(qos byte) {
			_, err := fmt.Fprintln(input, qos)
			require.NoError(t, err)
			check("published")
		},
		disconnect: func() {
			_, err := fmt.Fprintln(input, -1)
			require.NoError(t, err)
			require.NoError(t, wait())
		},
	}
}
