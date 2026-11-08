package gb28181

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/emiago/sipgo"
	"github.com/emiago/sipgo/sip"

	"github.com/dengxinlin/iot-platform/pkg/clock"
)

// 设备默认参数。
const (
	defaultDeviceExpires = 3600
	// DefaultCatalogBudget 是 UDP 信令下单条目录报文体的字节预算。sipgo 拒绝发送超过
	// UDPMTUSize-200（1300）字节的 UDP 报文，SIP 头约占 400～500 字节，因此报文体控制在 800 字节内。
	DefaultCatalogBudget = 800
	// TCPCatalogBudget 是 TCP 信令下单条目录报文体的字节预算。
	TCPCatalogBudget     = 64 << 10
	defaultMediaPortBase = 15060
	mediaPortSpan        = 100
	deviceOpTimeout      = 10 * time.Second
)

// ErrCatalogItemTooLarge 表示单个目录项编码后就超过了报文预算。
var ErrCatalogItemTooLarge = errors.New("gb28181: catalog item exceeds message budget")

// DeviceConfig 是模拟设备配置。
type DeviceConfig struct {
	// ID 是设备编码，Password 是注册口令。
	ID       string
	Password string
	// ServerID、ServerRealm、ServerAddr 是平台编码、SIP 域与信令地址。
	ServerID    string
	ServerRealm string
	ServerAddr  string
	// Transport 是信令传输协议：UDP 或 TCP。
	Transport string
	// Host、Port 是本端信令监听地址；Port 为 0 时随机。
	Host string
	Port int
	// Expires 是注册有效期（秒），默认 3600。
	Expires int
	// Channels 是目录中的通道。
	Channels []CatalogItem
	// CatalogBudget 是单条目录报文体的字节预算，默认按信令传输协议选择。
	CatalogBudget int
	// Media 发送媒体流。
	Media MediaSender
	// MediaIP 是应答 SDP 的媒体地址（设备侧发流服务的地址）。
	MediaIP string
	// MediaPortBase 是 UDP 发流源端口的起始值，默认 15060，循环使用 100 个端口。
	MediaPortBase int
	// Clock 默认真实时钟；Logger 默认丢弃。
	Clock  clock.Clock
	Logger *slog.Logger
}

// DeviceStats 是设备侧计数。
type DeviceStats struct {
	Invites      int64
	Byes         int64
	CatalogPages int64
	MediaErrors  int64
}

// deviceCall 是设备侧的一路点播对话。
type deviceCall struct {
	dlg     *sipgo.DialogServerSession
	channel string
	ssrc    string
}

// Device 是 GB28181 模拟设备（IPC / NVR）。
type Device struct {
	cfg DeviceConfig
	ep  *endpoint
	log *slog.Logger

	// ctx 是设备生命周期上下文，Close 时取消，用于处理器派生的后台工作。
	ctx    context.Context //nolint:containedctx // 设备级生命周期，处理器回调没有调用方上下文
	cancel context.CancelFunc
	bg     sync.WaitGroup
	// bgMu 保护 closing：Close 之后不再派生后台任务，避免 WaitGroup 在 Wait 期间被 Add。
	bgMu    sync.Mutex
	closing bool

	regMu     sync.Mutex
	regCallID sip.CallIDHeader
	regCSeq   uint32

	mu    sync.Mutex
	calls map[string]*deviceCall

	sn        atomic.Uint32
	mediaPort atomic.Uint32
	// answerSSRC 非空时，应答与发流使用该 SSRC 而不是邀请中的 y=（模拟不按平台分配 SSRC 的设备）。
	answerSSRC atomic.Pointer[string]

	invites, byes, catalogPages, mediaErrors atomic.Int64
}

// NewDevice 校验配置并开始监听。调用方负责 Close。
func NewDevice(ctx context.Context, cfg DeviceConfig) (*Device, error) {
	if err := cfg.normalize(); err != nil {
		return nil, err
	}
	ep, err := newEndpoint(ctx, cfg.ID, cfg.Host, cfg.Port, cfg.Logger)
	if err != nil {
		return nil, err
	}
	dctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	d := &Device{
		cfg: cfg, ep: ep, log: cfg.Logger, ctx: dctx, cancel: cancel,
		calls:     make(map[string]*deviceCall),
		regCallID: sip.CallIDHeader(sip.GenerateTagN(24) + "@" + cfg.Host),
	}
	ep.srv.OnMessage(d.handleMessage)
	ep.srv.OnInvite(d.handleInvite)
	ep.srv.OnAck(d.handleAck)
	ep.srv.OnBye(d.handleBye)
	if err := ep.serve(ctx); err != nil {
		cancel()
		return nil, err
	}
	return d, nil
}

func (c *DeviceConfig) normalize() error {
	if err := errors.Join(ValidateID(c.ID), ValidateID(c.ServerID), ValidateRealm(c.ServerRealm)); err != nil {
		return err
	}
	c.Transport = strings.ToUpper(c.Transport)
	if c.Transport != SignalUDP && c.Transport != SignalTCP {
		return fmt.Errorf("gb28181: unsupported signal transport %q", c.Transport)
	}
	if c.Host == "" || c.ServerAddr == "" || c.Media == nil || c.MediaIP == "" {
		return errors.New("gb28181: device config requires Host, ServerAddr, Media and MediaIP")
	}
	if c.Expires <= 0 {
		c.Expires = defaultDeviceExpires
	}
	if c.CatalogBudget <= 0 {
		c.CatalogBudget = DefaultCatalogBudget
		if c.Transport == SignalTCP {
			c.CatalogBudget = TCPCatalogBudget
		}
	}
	if c.MediaPortBase <= 0 {
		c.MediaPortBase = defaultMediaPortBase
	}
	if c.Clock == nil {
		c.Clock = clock.Real()
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.DiscardHandler)
	}
	return nil
}

// Addr 返回本端信令地址。
func (d *Device) Addr() string { return d.ep.addr() }

// Stats 返回计数快照。
func (d *Device) Stats() DeviceStats {
	return DeviceStats{
		Invites: d.invites.Load(), Byes: d.byes.Load(), CatalogPages: d.catalogPages.Load(),
		MediaErrors: d.mediaErrors.Load(),
	}
}

// ActiveCalls 返回进行中的点播数。
func (d *Device) ActiveCalls() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.calls)
}

// SetAnswerSSRC 让后续点播的应答与发流使用指定 SSRC（十进制字符串），模拟不遵守平台分配 SSRC 的设备；
// 传空字符串恢复为使用邀请中的 SSRC。
func (d *Device) SetAnswerSSRC(ssrc string) {
	d.answerSSRC.Store(&ssrc)
}

// Close 停止后台工作并关闭监听。
func (d *Device) Close() error {
	d.bgMu.Lock()
	d.closing = true
	d.bgMu.Unlock()
	d.cancel()
	d.bg.Wait()
	return d.ep.close()
}

// spawn 派生一个由设备持有的后台任务；设备关闭后不再派生。
func (d *Device) spawn(fn func()) {
	d.bgMu.Lock()
	defer d.bgMu.Unlock()
	if d.closing {
		return
	}
	d.bg.Go(fn)
}

// Register 注册到平台；收到 401 质询后用摘要认证重试。Call-ID 在多次注册间保持不变。
func (d *Device) Register(ctx context.Context) error {
	return d.register(ctx, d.cfg.Expires)
}

// Unregister 注销（Expires: 0）。
func (d *Device) Unregister(ctx context.Context) error {
	return d.register(ctx, 0)
}

func (d *Device) register(ctx context.Context, expires int) error {
	d.regMu.Lock()
	defer d.regMu.Unlock()
	req := newRequest(sip.REGISTER, d.cfg.ID, d.cfg.ServerID, d.cfg.ServerRealm, d.cfg.ServerAddr, d.cfg.Transport)
	// 注册的 To 与 From 都是设备自身的地址记录。
	req.ReplaceHeader(&sip.ToHeader{Address: sip.Uri{Scheme: "sip", User: d.cfg.ID, Host: d.cfg.ServerRealm}})
	contact := d.ep.contact(d.cfg.ID, d.cfg.Transport)
	req.AppendHeader(&contact)
	exp := sip.ExpiresHeader(expires) //nolint:gosec // 由配置或 0 给出，非负
	req.AppendHeader(&exp)
	callID := d.regCallID
	req.AppendHeader(&callID)
	d.regCSeq++
	req.AppendHeader(&sip.CSeqHeader{SeqNo: d.regCSeq, MethodName: sip.REGISTER})

	client := d.ep.client(d.cfg.Transport)
	res, err := client.Do(ctx, req)
	if err != nil {
		return fmt.Errorf("gb28181: register: %w", err)
	}
	if res.StatusCode == sip.StatusUnauthorized {
		res, err = client.DoDigestAuth(ctx, req, res, sipgo.DigestAuth{Username: d.cfg.ID, Password: d.cfg.Password})
		if err != nil {
			return fmt.Errorf("gb28181: register with digest: %w", err)
		}
		d.regCSeq = req.CSeq().SeqNo
	}
	if !res.IsSuccess() {
		return fmt.Errorf("%w: register got %d", ErrUnexpectedStatus, res.StatusCode)
	}
	return nil
}

// Keepalive 发送一次心跳。
func (d *Device) Keepalive(ctx context.Context) error {
	msg := Keepalive{CmdType: CmdKeepalive, SN: int(d.sn.Add(1)), DeviceID: d.cfg.ID, Status: "OK"}
	body, err := MarshalMANSCDP(msg)
	if err != nil {
		return err
	}
	return d.sendMessage(ctx, body)
}

// RunKeepalive 按 interval 周期发送心跳，直到 ctx 结束；单次失败只记录日志。
func (d *Device) RunKeepalive(ctx context.Context, interval time.Duration) error {
	t := d.cfg.Clock.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C():
			if err := d.Keepalive(ctx); err != nil {
				d.log.Warn("keepalive failed", slog.Any("error", err))
			}
		}
	}
}

func (d *Device) sendMessage(ctx context.Context, body []byte) error {
	req := newRequest(sip.MESSAGE, d.cfg.ID, d.cfg.ServerID, d.cfg.ServerRealm, d.cfg.ServerAddr, d.cfg.Transport)
	setBody(req, ContentTypeMANSCDP, body)
	res, err := d.ep.do(ctx, req)
	if err != nil {
		return err
	}
	if !res.IsSuccess() {
		return fmt.Errorf("%w: message got %d", ErrUnexpectedStatus, res.StatusCode)
	}
	return nil
}

func (d *Device) handleMessage(req *sip.Request, tx sip.ServerTransaction) {
	env, err := PeekMANSCDP(req.Body())
	if err != nil {
		respond(d.log, tx, req, sip.StatusBadRequest, "Bad Request")
		return
	}
	if env.Category != CategoryQuery || env.CmdType != CmdCatalog {
		respond(d.log, tx, req, sip.StatusOK, "OK")
		return
	}
	// 先应答 200，再以独立的 MESSAGE 返回目录（GB/T 28181 §9.5.2）。
	respond(d.log, tx, req, sip.StatusOK, "OK")
	d.spawn(func() {
		ctx, cancel := context.WithTimeout(d.ctx, deviceOpTimeout)
		defer cancel()
		if err := d.sendCatalog(ctx, env.SN); err != nil {
			d.log.Warn("send catalog failed", slog.Int("sn", env.SN), slog.Any("error", err))
		}
	})
}

func (d *Device) sendCatalog(ctx context.Context, sn int) error {
	pages, err := PaginateCatalog(d.cfg.ID, sn, d.cfg.Channels, d.cfg.CatalogBudget)
	if err != nil {
		return err
	}
	for _, body := range pages {
		if err := d.sendMessage(ctx, body); err != nil {
			return err
		}
		d.catalogPages.Add(1)
	}
	return nil
}

// PaginateCatalog 把目录拆成多条报文，每条报文体不超过 budget 字节；每条的 SumNum 都是总数。
func PaginateCatalog(deviceID string, sn int, items []CatalogItem, budget int) ([][]byte, error) {
	encode := func(page []CatalogItem) ([]byte, error) {
		return MarshalMANSCDP(CatalogResponse{
			CmdType: CmdCatalog, SN: sn, DeviceID: deviceID, SumNum: len(items),
			DeviceList: CatalogList{Num: len(page), Items: page},
		})
	}
	if len(items) == 0 {
		body, err := encode(nil)
		if err != nil {
			return nil, err
		}
		return [][]byte{body}, nil
	}
	var pages [][]byte
	start := 0
	for start < len(items) {
		var last []byte
		end := start
		for end < len(items) {
			body, err := encode(items[start : end+1])
			if err != nil {
				return nil, err
			}
			if len(body) > budget {
				break
			}
			last, end = body, end+1
		}
		if end == start {
			return nil, fmt.Errorf("%w: item %s", ErrCatalogItemTooLarge, items[start].DeviceID)
		}
		pages = append(pages, last)
		start = end
	}
	return pages, nil
}
