package gb28181

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/emiago/sipgo/sip"

	"github.com/dengxinlin/iot-platform/pkg/clock"
)

// 平台侧错误。
var (
	// ErrDeviceOffline 表示设备未注册或注册已过期。
	ErrDeviceOffline = errors.New("gb28181: device offline")
	// ErrUnexpectedStatus 表示对端返回了非 2xx 的最终响应。
	ErrUnexpectedStatus = errors.New("gb28181: unexpected sip status")
)

// 平台默认参数。
const (
	defaultRegisterExpires = 3600
	defaultNonceTTL        = 5 * time.Minute
)

// PlatformConfig 是平台侧 SIP 服务配置。
type PlatformConfig struct {
	// ID 是平台国标编码（类型编码 200）。
	ID string
	// Realm 是 SIP 域，为空时取 ID 前 10 位。
	Realm string
	// Host、Port 是信令监听地址；Port 为 0 时随机。
	Host string
	Port int
	// Passwords 查询设备注册口令。
	Passwords PasswordLookup
	// NonceKey 是摘要认证 nonce 的 HMAC 密钥。
	NonceKey []byte
	// NonceTTL 是 nonce 有效期，默认 5 分钟。
	NonceTTL time.Duration
	// MaxExpires 是注册有效期上限（秒），默认 3600。
	MaxExpires int
	// Media 是收流媒体服务。
	Media MediaServer
	// MediaIP 是写入邀请 SDP c= 行的收流地址（设备能访问到的媒体服务地址）。
	MediaIP string
	// Location 是注册响应 Date 头使用的时区，默认东八区。
	Location *time.Location
	// Clock 提供当前时间，默认真实时钟。
	Clock clock.Clock
	// Logger 默认丢弃。
	Logger *slog.Logger
}

// RegisteredDevice 是已注册设备的快照。
type RegisteredDevice struct {
	ID            string
	Transport     string
	Source        string
	Contact       string
	RegisteredAt  time.Time
	ExpiresAt     time.Time
	LastKeepalive time.Time
	Keepalives    int
}

// PlatformStats 是平台侧计数，供验证与观测使用。
type PlatformStats struct {
	Challenges    int64
	Registrations int64
	AuthFailures  int64
	Keepalives    int64
	CatalogPages  int64
	// SourceRejects 是因源地址与注册源地址不一致而被拒绝的 MESSAGE / BYE 数。
	SourceRejects int64
}

// Platform 是平台侧 SIP 服务原型。
type Platform struct {
	cfg  PlatformConfig
	auth *Authenticator
	ep   *endpoint
	log  *slog.Logger

	mu       sync.Mutex
	devices  map[string]*RegisteredDevice
	catalogs map[catalogKey]*catalogCollector
	plays    map[string]*PlaySession

	sn      atomic.Uint32
	ssrcSeq atomic.Uint32

	challenges, registrations, authFailures, keepalives, catalogPages, sourceRejects atomic.Int64
}

// NewPlatform 校验配置、监听信令端口并开始服务。调用方负责 Close。
func NewPlatform(ctx context.Context, cfg PlatformConfig) (*Platform, error) {
	if err := cfg.normalize(); err != nil {
		return nil, err
	}
	ep, err := newEndpoint(ctx, cfg.ID, cfg.Host, cfg.Port, cfg.Logger)
	if err != nil {
		return nil, err
	}
	p := &Platform{
		cfg: cfg,
		auth: &Authenticator{
			Realm: cfg.Realm, Key: cfg.NonceKey, TTL: cfg.NonceTTL, Passwords: cfg.Passwords, Clock: cfg.Clock,
			Used: &MemoryNonceStore{Clock: cfg.Clock},
		},
		ep:       ep,
		log:      cfg.Logger,
		devices:  make(map[string]*RegisteredDevice),
		catalogs: make(map[catalogKey]*catalogCollector),
		plays:    make(map[string]*PlaySession),
	}
	ep.srv.OnRegister(p.handleRegister)
	ep.srv.OnMessage(p.handleMessage)
	ep.srv.OnBye(p.handleBye)
	if err := ep.serve(ctx); err != nil {
		return nil, err
	}
	return p, nil
}

func (c *PlatformConfig) normalize() error {
	if err := ValidateID(c.ID); err != nil {
		return err
	}
	if c.Realm == "" {
		c.Realm = c.ID[:RealmLength]
	}
	if err := ValidateRealm(c.Realm); err != nil {
		return err
	}
	if c.Passwords == nil || c.Media == nil || len(c.NonceKey) == 0 || c.MediaIP == "" || c.Host == "" {
		return errors.New("gb28181: platform config requires Host, Passwords, NonceKey, Media and MediaIP")
	}
	if c.NonceTTL <= 0 {
		c.NonceTTL = defaultNonceTTL
	}
	if c.MaxExpires <= 0 {
		c.MaxExpires = defaultRegisterExpires
	}
	if c.Location == nil {
		c.Location = time.FixedZone("CST", 8*3600)
	}
	if c.Clock == nil {
		c.Clock = clock.Real()
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.DiscardHandler)
	}
	return nil
}

// Addr 返回信令地址 host:port（UDP 与 TCP 相同）。
func (p *Platform) Addr() string { return p.ep.addr() }

// Realm 返回 SIP 域。
func (p *Platform) Realm() string { return p.cfg.Realm }

// Close 停止服务。
func (p *Platform) Close() error { return p.ep.close() }

// Device 返回已注册且未过期的设备快照。
func (p *Platform) Device(id string) (RegisteredDevice, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	d, ok := p.devices[id]
	if !ok || !p.cfg.Clock.Now().Before(d.ExpiresAt) {
		return RegisteredDevice{}, false
	}
	return *d, true
}

// Stats 返回计数快照。
func (p *Platform) Stats() PlatformStats {
	return PlatformStats{
		Challenges:    p.challenges.Load(),
		Registrations: p.registrations.Load(),
		AuthFailures:  p.authFailures.Load(),
		Keepalives:    p.keepalives.Load(),
		CatalogPages:  p.catalogPages.Load(),
		SourceRejects: p.sourceRejects.Load(),
	}
}

func (p *Platform) handleRegister(req *sip.Request, tx sip.ServerTransaction) {
	id := fromUser(req)
	if err := ValidateID(id); err != nil {
		respond(p.log, tx, req, sip.StatusBadRequest, "Bad Request")
		return
	}
	authz := ""
	if h := req.GetHeader("Authorization"); h != nil {
		authz = h.Value()
	}
	err := p.auth.Verify(DigestRequest{
		Method: sip.REGISTER.String(), RequestURI: req.Recipient.String(), Authorization: authz, ExpectedUser: id,
		Source: req.Source(),
	})
	if err != nil {
		p.rejectRegister(req, tx, id, err)
		return
	}
	expires := registerExpires(req, p.cfg.MaxExpires)
	now := p.cfg.Clock.Now()
	p.mu.Lock()
	if expires == 0 {
		delete(p.devices, id)
	} else {
		prev := p.devices[id]
		dev := &RegisteredDevice{
			ID: id, Transport: req.Transport(), Source: req.Source(), RegisteredAt: now,
			ExpiresAt: now.Add(time.Duration(expires) * time.Second),
		}
		if c := req.Contact(); c != nil {
			dev.Contact = c.Address.String()
		}
		if prev != nil {
			dev.LastKeepalive, dev.Keepalives = prev.LastKeepalive, prev.Keepalives
		}
		p.devices[id] = dev
	}
	p.mu.Unlock()
	p.registrations.Add(1)
	exp := sip.ExpiresHeader(expires) //nolint:gosec // registerExpires 已限制在 [0, MaxExpires]
	respond(p.log, tx, req, sip.StatusOK, "OK", dateHeader(now.In(p.cfg.Location)), &exp)
	p.log.Info("device registered", slog.String("device_id", id), slog.Int("expires", expires),
		slog.String("source", req.Source()), slog.String("transport", req.Transport()))
}

func (p *Platform) rejectRegister(req *sip.Request, tx sip.ServerTransaction, id string, err error) {
	switch {
	case errors.Is(err, ErrNoCredentials), errors.Is(err, ErrStaleNonce), errors.Is(err, ErrNonceMismatch):
		if errors.Is(err, ErrNonceMismatch) {
			// nonce 不是为该源地址签发的：可能是伪造或截获后从其他地址重放，也可能是 NAT 映射恰好变化。
			// 重新质询即可（攻击者拿不到口令，无法完成新一轮认证），同时计数并告警。
			p.authFailures.Add(1)
			p.log.Warn("register nonce source mismatch", slog.String("device_id", id),
				slog.String("source", req.Source()))
		}
		p.challenges.Add(1)
		chal := sip.NewHeader("WWW-Authenticate", p.auth.Challenge(req.Source(), errors.Is(err, ErrStaleNonce)))
		respond(p.log, tx, req, sip.StatusUnauthorized, "Unauthorized", chal)
	default:
		p.authFailures.Add(1)
		p.log.Warn("device register rejected", slog.String("device_id", id), slog.Any("error", err))
		respond(p.log, tx, req, sip.StatusForbidden, "Forbidden")
	}
}

// registerExpires 取 Contact 的 expires 参数或 Expires 头，缺省为上限值，并限制在 [0, maxExpires]。
func registerExpires(req *sip.Request, maxExpires int) int {
	expires := maxExpires
	if h := req.GetHeader("Expires"); h != nil {
		if v, err := strconv.Atoi(h.Value()); err == nil {
			expires = v
		}
	}
	if c := req.Contact(); c != nil && c.Params != nil {
		if s, ok := c.Params.Get("expires"); ok {
			if v, err := strconv.Atoi(s); err == nil {
				expires = v
			}
		}
	}
	return min(max(expires, 0), maxExpires)
}

func (p *Platform) handleMessage(req *sip.Request, tx sip.ServerTransaction) {
	id := fromUser(req)
	dev, ok := p.Device(id)
	if !ok {
		// 未注册设备的消息一律拒绝，设备收到 403 后应重新注册。
		respond(p.log, tx, req, sip.StatusForbidden, "Forbidden")
		return
	}
	if !p.fromSource(dev.ID, dev.Source, dev.Transport, req) {
		respond(p.log, tx, req, sip.StatusForbidden, "Forbidden")
		return
	}
	env, err := PeekMANSCDP(req.Body())
	if err != nil {
		p.log.Warn("bad manscdp", slog.String("device_id", id), slog.Any("error", err))
		respond(p.log, tx, req, sip.StatusBadRequest, "Bad Request")
		return
	}
	switch {
	case env.Category == CategoryNotify && env.CmdType == CmdKeepalive:
		p.onKeepalive(id)
	case env.Category == CategoryResponse && env.CmdType == CmdCatalog:
		if err := p.onCatalog(id, req.Body()); err != nil {
			p.log.Warn("bad catalog response", slog.String("device_id", id), slog.Any("error", err))
			respond(p.log, tx, req, sip.StatusBadRequest, "Bad Request")
			return
		}
	default:
		p.log.Info("unhandled manscdp", slog.String("device_id", id), slog.String("category", env.Category),
			slog.String("cmd_type", env.CmdType))
	}
	respond(p.log, tx, req, sip.StatusOK, "OK")
}

// fromSource 校验设备发来的请求是否来自注册时的信令源地址与传输协议。From 头可以任意伪造，
// 只凭 From 判断设备会让任何能访问信令端口的一方注入心跳、伪造目录分片或挂断点播。
// TCP 下源地址即连接对端地址，因此同时约束了「必须复用注册时的连接」。
func (p *Platform) fromSource(deviceID, source, transport string, req *sip.Request) bool {
	if req.Source() == source && req.Transport() == transport {
		return true
	}
	p.sourceRejects.Add(1)
	p.log.Warn("request from unregistered source rejected", slog.String("device_id", deviceID),
		slog.String("method", req.Method.String()), slog.String("source", req.Source()),
		slog.String("registered_source", source), slog.String("transport", req.Transport()))
	return false
}

func (p *Platform) onKeepalive(id string) {
	now := p.cfg.Clock.Now()
	p.mu.Lock()
	if d, ok := p.devices[id]; ok {
		d.LastKeepalive = now
		d.Keepalives++
	}
	p.mu.Unlock()
	p.keepalives.Add(1)
}

func (p *Platform) onCatalog(id string, body []byte) error {
	var resp CatalogResponse
	if err := UnmarshalMANSCDP(body, &resp); err != nil {
		return err
	}
	p.catalogPages.Add(1)
	p.mu.Lock()
	col := p.catalogs[catalogKey{deviceID: id, sn: resp.SN}]
	p.mu.Unlock()
	if col == nil {
		return nil // 迟到或未知 SN 的分片：忽略
	}
	col.add(resp)
	return nil
}

// QueryCatalog 向设备发起目录查询，并聚合多条 Response 报文直到条目数达到 SumNum。
func (p *Platform) QueryCatalog(ctx context.Context, deviceID string) ([]CatalogItem, error) {
	dev, ok := p.Device(deviceID)
	if !ok {
		return nil, ErrDeviceOffline
	}
	sn := int(p.sn.Add(1))
	key := catalogKey{deviceID: deviceID, sn: sn}
	col := newCatalogCollector()
	p.mu.Lock()
	p.catalogs[key] = col
	p.mu.Unlock()
	defer func() {
		p.mu.Lock()
		delete(p.catalogs, key)
		p.mu.Unlock()
	}()

	body, err := MarshalMANSCDP(CatalogQuery{CmdType: CmdCatalog, SN: sn, DeviceID: deviceID})
	if err != nil {
		return nil, err
	}
	req := newRequest(sip.MESSAGE, p.cfg.ID, deviceID, p.cfg.Realm, dev.Source, dev.Transport)
	setBody(req, ContentTypeMANSCDP, body)
	res, err := p.ep.do(ctx, req)
	if err != nil {
		return nil, err
	}
	if !res.IsSuccess() {
		return nil, fmt.Errorf("%w: catalog query got %d", ErrUnexpectedStatus, res.StatusCode)
	}
	select {
	case <-col.done:
		return col.result(), nil
	case <-ctx.Done():
		return nil, fmt.Errorf("gb28181: wait catalog (%d/%d): %w", len(col.result()), col.total(), ctx.Err())
	}
}

type catalogKey struct {
	deviceID string
	sn       int
}

// catalogCollector 聚合同一 SN 的多条目录报文，按 DeviceID 去重（UDP 重传会产生重复分片）。
type catalogCollector struct {
	mu    sync.Mutex
	items map[string]CatalogItem
	order []string
	sum   int
	done  chan struct{}
	once  sync.Once
}

func newCatalogCollector() *catalogCollector {
	return &catalogCollector{items: make(map[string]CatalogItem), sum: -1, done: make(chan struct{})}
}

func (c *catalogCollector) add(resp CatalogResponse) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sum = resp.SumNum
	for i := range resp.DeviceList.Items {
		it := &resp.DeviceList.Items[i]
		if _, dup := c.items[it.DeviceID]; !dup {
			c.order = append(c.order, it.DeviceID)
		}
		c.items[it.DeviceID] = *it
	}
	if len(c.items) >= c.sum {
		c.once.Do(func() { close(c.done) })
	}
}

func (c *catalogCollector) result() []CatalogItem {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]CatalogItem, 0, len(c.order))
	for _, id := range c.order {
		out = append(out, c.items[id])
	}
	return out
}

func (c *catalogCollector) total() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sum
}

// Plays 返回进行中的点播（按 Call-ID 排序），用于验证与观测。
func (p *Platform) Plays() []*PlaySession {
	p.mu.Lock()
	defer p.mu.Unlock()
	keys := slices.Sorted(maps.Keys(p.plays))
	out := make([]*PlaySession, 0, len(keys))
	for _, k := range keys {
		out = append(out, p.plays[k])
	}
	return out
}
