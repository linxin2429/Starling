// Command mochiserver 是单机容量测试的本地对端。只接受回环监听地址，不访问平台或使用真实设备凭据。
package main

import (
	"context"
	"encoding/json/v2"
	"errors"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/listeners"
	"github.com/mochi-mqtt/server/v2/packets"

	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/protocol/identity"
	"github.com/linxin2429/Starling/protocol/topic"
)

type hook struct {
	mqtt.HookBase
	clk    clock.Clock
	server *mqtt.Server
	logger *slog.Logger
	times  sync.Map
}

func (*hook) ID() string { return "simulator-load" }
func (*hook) Provides(k byte) bool {
	switch k {
	case mqtt.OnConnectAuthenticate, mqtt.OnACLCheck, mqtt.OnPublish, mqtt.OnPublished, mqtt.OnSessionEstablished:
		return true
	default:
		return false
	}
}
func (*hook) OnConnectAuthenticate(*mqtt.Client, packets.Packet) bool { return true }
func (*hook) OnACLCheck(*mqtt.Client, string, bool) bool              { return true }

func (h *hook) OnSessionEstablished(c *mqtt.Client, _ packets.Packet) {
	if _, dn, err := identity.ParseClientID(c.ID); err == nil {
		h.times.Store(dn, h.clk.Now())
	}
}

func (*hook) OnPublish(c *mqtt.Client, p packets.Packet) (packets.Packet, error) {
	if c.Net.Inline {
		return p, nil
	}
	return p, packets.CodeSuccessIgnore
}

func (h *hook) OnPublished(c *mqtt.Client, p packets.Packet) {
	if c.Net.Inline {
		return
	}
	name, b := reply(p.TopicName, p.Payload)
	if name == "" {
		return
	}
	if err := h.server.Publish(name, b, false, 1); err != nil {
		h.logger.Error("回写上行应答失败", log.Err(err))
	}
}

func reply(name string, p []byte) (string, []byte) {
	info, err := topic.Classify(name)
	if err != nil || info.ReplyTopic() == "" {
		return "", nil
	}
	if info.Kind == topic.KindUpRaw {
		if len(p) < 13 || p[0] != 1 || p[2] != 1 || p[3] < 1 || p[3] > 64 || int(p[3])+12 > len(p) {
			return "", nil
		}
		b := make([]byte, 14+int(p[3]))
		b[0], b[1], b[3] = 1, 6, p[3]
		copy(b[4:], p[4:4+int(p[3])])
		b[len(b)-1] = 200
		return info.ReplyTopic(), b
	}
	req, err := alink.ParseRequest(p)
	if err != nil || req.NoReply || req.ID == "" {
		return "", nil
	}
	out, err := alink.EncodeReply(alink.Reply{ID: req.ID, Code: alink.CodeOK})
	if err != nil {
		return "", nil
	}
	return info.ReplyTopic(), out
}

// 本地容量测试使用 UUID 作为 deviceName，保留真实的连接时间抽样过程。
func (h *hook) device(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	at, ok := h.times.Load(id)
	if !ok {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	data := map[string]any{
		"name":         "devices/" + id,
		"connectivity": map[string]any{"state": "STATE_ONLINE", "changeTime": at},
	}
	if err := json.MarshalWrite(w, data); err != nil {
		h.logger.WarnContext(r.Context(), "写入状态时间失败", log.Err(err))
	}
}

type options struct {
	mqtt, http, dir                   string
	devices, rate, connect            int
	duration, margin, hold, reconnect time.Duration
}

func parse(args []string) (options, error) {
	var o options
	flags := flag.NewFlagSet("mochiserver", flag.ContinueOnError)
	flags.StringVar(&o.mqtt, "mqtt", "127.0.0.1:0", "MQTT 回环监听地址")
	flags.StringVar(&o.http, "http", "127.0.0.1:0", "校时接口回环监听地址")
	flags.StringVar(&o.dir, "dir", "", "新建容量测试材料的目录，留空时只运行服务端")
	flags.IntVar(&o.devices, "devices", 100000, "模拟设备数")
	flags.IntVar(&o.rate, "rate", 10000, "每秒上行总数")
	flags.IntVar(&o.connect, "connect-rate", 1000, "每秒建连数")
	flags.DurationVar(&o.duration, "duration", 10*time.Minute, "计量阶段时长")
	flags.DurationVar(&o.margin, "margin", 60*time.Second, "最后一台开始建连后的余量")
	flags.DurationVar(&o.hold, "hold", 2*time.Minute, "断开后的等待时间，0 禁用动作")
	flags.DurationVar(&o.reconnect, "reconnect-over", 0, "等待期满后分散重连的时长，默认同时重连")
	if err := flags.Parse(args); err != nil {
		return options{}, err
	}
	return o, nil
}

func main() {
	o, err := parse(os.Args[1:])
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		os.Exit(2)
	}
	logger, _, err := log.New(log.Config{Level: "info"}, os.Stderr, slog.String(log.KeyService, "mochiserver"))
	if err != nil {
		os.Exit(1)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err = serve(ctx, logger, o)
	stop()
	if err != nil {
		logger.ErrorContext(ctx, "容量测试服务端失败", log.Err(err))
		os.Exit(1)
	}
}

func serve(ctx context.Context, logger *slog.Logger, o options) error {
	for _, addr := range []string{o.mqtt, o.http} {
		a, err := netip.ParseAddrPort(addr)
		if err != nil || !a.Addr().IsLoopback() {
			return errors.New("只允许回环监听地址")
		}
	}
	caps := mqtt.NewDefaultServerCapabilities()
	caps.MaximumClientWritesPending = 64
	caps.TopicAliasMaximum = 0
	server := mqtt.New(&mqtt.Options{Capabilities: caps, InlineClient: true, Logger: logger})
	h := &hook{clk: clock.Real(), server: server, logger: logger}
	if err := server.AddHook(h, nil); err != nil {
		return err
	}
	defer server.Close()
	broker := listeners.NewTCP(listeners.Config{ID: "capacity", Address: o.mqtt})
	if err := server.AddListener(broker); err != nil {
		return err
	}
	if err := server.Serve(); err != nil {
		return err
	}
	ln, err := new(net.ListenConfig).Listen(ctx, "tcp", o.http)
	if err != nil {
		return err
	}
	defer ln.Close()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/devices/{id}", h.device)
	httpd := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second, WriteTimeout: 10 * time.Second}
	o.mqtt, o.http = broker.Address(), ln.Addr().String()
	if o.dir != "" {
		if err := fixture(o); err != nil {
			return err
		}
	}
	logger.InfoContext(ctx, "容量测试对端已启动", "mqtt", o.mqtt, "http", o.http, "dir", o.dir)
	done := make(chan error, 1)
	go func() { done <- httpd.Serve(ln) }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		if err := httpd.Close(); err != nil {
			return err
		}
		if err := <-done; !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	}
}
