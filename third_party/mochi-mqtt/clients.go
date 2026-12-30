// SPDX-License-Identifier: MIT
// SPDX-FileCopyrightText: 2023 mochi-mqtt, mochi-co
// SPDX-FileContributor: mochi-co

package mqtt

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/xid"

	"github.com/mochi-mqtt/server/v2/packets"
)

const (
	defaultKeepalive             uint16 = 10 // the default connection keepalive value in seconds.
	defaultClientProtocolVersion byte   = 4  // the default mqtt protocol version of connecting clients (if somehow unspecified).
	minimumKeepalive             uint16 = 5  // the minimum recommended keepalive - values under with display a warning.
)

var (
	ErrMinimumKeepalive = errors.New("client keepalive is below minimum recommended value and may exhibit connection instability")
)

// ReadFn is the function signature for the function used for reading and processing new packets.
type ReadFn func(*Client, packets.Packet) error

// Clients contains a map of the clients known by the broker.
type Clients struct {
	internal map[string]*Client // clients known by the broker, keyed on client id.
	sync.RWMutex
}

// NewClients returns an instance of Clients.
func NewClients() *Clients {
	return &Clients{
		internal: make(map[string]*Client),
	}
}

// Add adds a new client to the clients map, keyed on client id.
func (cl *Clients) Add(val *Client) {
	cl.Lock()
	defer cl.Unlock()
	cl.internal[val.ID] = val
}

// GetAll returns all the clients.
func (cl *Clients) GetAll() map[string]*Client {
	cl.RLock()
	defer cl.RUnlock()
	m := map[string]*Client{}
	for k, v := range cl.internal {
		m[k] = v
	}
	return m
}

// 清理只在锁内取快照，避免在遍历连接时调用回调或重复取得读锁。
func (cl *Clients) disconnected() map[string]*Client {
	cl.RLock()
	defer cl.RUnlock()
	var stopped map[string]*Client
	for id, c := range cl.internal {
		if c.StopTime() == 0 {
			continue
		}
		if stopped == nil {
			stopped = make(map[string]*Client)
		}
		stopped[id] = c
	}
	return stopped
}

func (cl *Clients) snapshot() []*Client {
	cl.RLock()
	defer cl.RUnlock()
	all := make([]*Client, 0, len(cl.internal))
	for _, c := range cl.internal {
		all = append(all, c)
	}
	return all
}

// Get returns the value of a client if it exists.
func (cl *Clients) Get(id string) (*Client, bool) {
	cl.RLock()
	defer cl.RUnlock()
	val, ok := cl.internal[id]
	return val, ok
}

// Len returns the length of the clients map.
func (cl *Clients) Len() int {
	cl.RLock()
	defer cl.RUnlock()
	val := len(cl.internal)
	return val
}

// Delete removes a client from the internal map.
func (cl *Clients) Delete(id string) {
	cl.Lock()
	defer cl.Unlock()
	delete(cl.internal, id)
}

// GetByListener returns clients matching a listener id.
func (cl *Clients) GetByListener(id string) []*Client {
	cl.RLock()
	defer cl.RUnlock()
	// 已持有读锁，不能再调用 Len 重复获取，否则会与等待写锁的协程互相等待。
	clients := make([]*Client, 0, len(cl.internal))
	for _, client := range cl.internal {
		if client.Net.Listener == id && !client.Closed() {
			clients = append(clients, client)
		}
	}
	return clients
}

// Client contains information about a client known by the broker.
type Client struct {
	Properties   ClientProperties // client properties
	State        ClientState      // the operational state of the client.
	Net          ClientConnection // network connection state of the client
	ID           string           // the client id.
	ops          *ops             // ops provides a reference to server ops.
	sync.RWMutex                  // mutex
}

// ClientConnection contains the connection transport and metadata for the client.
type ClientConnection struct {
	Conn     net.Conn      // the net.Conn used to establish the connection
	bconn    *bufio.Reader // a buffered net.Conn for reading packets
	outbuf   *bytes.Buffer // a buffer for writing packets
	Remote   string        // the remote address of the client
	Listener string        // listener id of the client
	Inline   bool          // if true, the client is the built-in 'inline' embedded client
}

// ClientProperties contains the properties which define the client behaviour.
type ClientProperties struct {
	Props           packets.Properties
	Will            Will
	Username        []byte
	ProtocolVersion byte
	Clean           bool
}

// Will contains the last will and testament details for a client connection.
type Will struct {
	Payload           []byte                 // -
	User              []packets.UserProperty // -
	TopicName         string                 // -
	Flag              uint32                 // 0,1
	WillDelayInterval uint32                 // -
	Qos               byte                   // -
	Retain            bool                   // -
}

// ClientState tracks the state of the client.
type ClientState struct {
	TopicAliases    TopicAliases         // a map of topic aliases
	stopCause       atomic.Value         // reason for stopping
	Inflight        *Inflight            // 出站报文及连接的双向流量配额
	Inbound         *Inflight            // 入站报文，标识符与出站报文相互独立（MQTT 2.2.1）
	Subscriptions   *Subscriptions       // a map of the subscription filters a client maintains
	disconnected    int64                // the time the client disconnected in unix time, for calculating expiry
	outbound        chan *packets.Packet // queue for pending outbound packets
	endOnce         sync.Once            // only end once
	isTakenOver     atomic.Bool          // used to identify orphaned clients
	publishMu       sync.Mutex           // 同一连接上分配报文标识符、登记和入队的顺序
	packetIDMu      sync.Mutex           // 分配标识符不应等待底层网络写入
	packetID        uint32               // the current highest packetID
	open            context.Context      // indicate that the client is open for packet exchange
	cancelOpen      context.CancelFunc   // cancel function for open context
	outboundQty     int32                // number of messages currently in the outbound queue
	Keepalive       uint16               // the number of seconds the connection can wait
	ServerKeepalive bool                 // keepalive was set by the server

	writing  bool
	pending  []*packets.Packet // 按需写入的等待队列，与 writing 一同由 publishMu 保护
	writers  sync.WaitGroup
	writeEnd atomic.Pointer[writeEnd] // 在写锁内标记短写或最后一帧，防止后续报文续写
}

// newClient returns a new instance of Client. This is almost exclusively used by Server
// for creating new clients, but it lives here because it's not dependent.
func newClient(c net.Conn, o *ops) *Client {
	ctx, cancel := context.WithCancel(context.Background())
	cl := &Client{
		State: ClientState{
			open:       ctx,
			cancelOpen: cancel,
			Keepalive:  defaultKeepalive,
		},
		Properties: ClientProperties{
			ProtocolVersion: defaultClientProtocolVersion, // default protocol version
		},
		ops: o,
	}

	maximum := o.options.Capabilities.TopicAliasMaximum
	if o.options.OnDemandWriteTimeout <= 0 {
		cl.State.Inflight = NewInflights()
		cl.State.Inbound = NewInflights()
		cl.State.Subscriptions = NewSubscriptions()
		cl.State.TopicAliases = NewTopicAliases(maximum)
		cl.State.outbound = make(chan *packets.Packet, o.options.Capabilities.MaximumClientWritesPending)
	} else {
		// 按需写入的连接不为在途报文、订阅和别名预分配空表。
		cl.State.Inflight = &Inflight{}
		cl.State.Inbound = &Inflight{}
		cl.State.Subscriptions = &Subscriptions{}
		cl.State.TopicAliases = TopicAliases{
			Inbound:  &InboundTopicAliases{maximum: maximum},
			Outbound: &OutboundTopicAliases{maximum: maximum},
		}
	}

	if c != nil {
		cl.Net = ClientConnection{
			Conn:   c,
			bconn:  bufio.NewReaderSize(c, o.options.ClientNetReadBufferSize),
			Remote: c.RemoteAddr().String(),
		}
	}

	return cl
}

// WriteLoop ranges over pending outbound messages and writes them to the client connection.
func (cl *Client) WriteLoop() {
	for {
		select {
		case pk := <-cl.State.outbound:
			if err := cl.WritePacket(*pk); err != nil {
				// TODO : Figure out what to do with error
				cl.ops.log.Debug("failed publishing packet", "error", err, "client", cl.ID, "packet", pk)
			}
			releaseQueued(pk)
			atomic.AddInt32(&cl.State.outboundQty, -1)
		case <-cl.State.open.Done():
			return
		}
	}
}

// ParseConnect parses the connect parameters and properties for a client.
func (cl *Client) ParseConnect(lid string, pk packets.Packet) {
	cl.Net.Listener = lid

	cl.Properties.ProtocolVersion = pk.ProtocolVersion
	cl.Properties.Username = pk.Connect.Username
	cl.Properties.Clean = pk.Connect.Clean
	cl.Properties.Props = pk.Properties.Copy(false)

	if cl.Properties.Props.ReceiveMaximum > cl.ops.options.Capabilities.MaximumInflight { // 3.3.4 Non-normative
		cl.Properties.Props.ReceiveMaximum = cl.ops.options.Capabilities.MaximumInflight
	}

	if pk.Connect.Keepalive <= minimumKeepalive {
		cl.ops.log.Warn(
			ErrMinimumKeepalive.Error(),
			"client", cl.ID,
			"keepalive", pk.Connect.Keepalive,
			"recommended", minimumKeepalive,
		)
	}

	cl.State.Keepalive = pk.Connect.Keepalive                                              // [MQTT-3.2.2-22]
	cl.State.Inflight.ResetReceiveQuota(int32(cl.ops.options.Capabilities.ReceiveMaximum)) // server receive max per client
	cl.State.Inflight.ResetSendQuota(int32(cl.Properties.Props.ReceiveMaximum))            // client receive max
	if cl.ops.options.OnDemandWriteTimeout > 0 {
		cl.State.TopicAliases.Outbound = &OutboundTopicAliases{maximum: cl.Properties.Props.TopicAliasMaximum}
	} else {
		cl.State.TopicAliases.Outbound = NewOutboundTopicAliases(cl.Properties.Props.TopicAliasMaximum)
	}

	cl.ID = pk.Connect.ClientIdentifier
	if cl.ID == "" {
		cl.ID = xid.New().String() // [MQTT-3.1.3-6] [MQTT-3.1.3-7]
		cl.Properties.Props.AssignedClientID = cl.ID
	}

	if pk.Connect.WillFlag {
		cl.Properties.Will = Will{
			Qos:               pk.Connect.WillQos,
			Retain:            pk.Connect.WillRetain,
			Payload:           pk.Connect.WillPayload,
			TopicName:         pk.Connect.WillTopic,
			WillDelayInterval: pk.Connect.WillProperties.WillDelayInterval,
			User:              pk.Connect.WillProperties.User,
		}
		if pk.Properties.SessionExpiryIntervalFlag &&
			pk.Properties.SessionExpiryInterval < pk.Connect.WillProperties.WillDelayInterval {
			cl.Properties.Will.WillDelayInterval = pk.Properties.SessionExpiryInterval
		}
		if pk.Connect.WillFlag {
			cl.Properties.Will.Flag = 1 // atomic for checking
		}
	}
}

// 按需模式单独设置读期限，心跳不能延长正在进行的网络写。
func (cl *Client) refreshDeadline(keepalive uint16) (time.Time, error) {
	var expiry time.Time // nil time can be used to disable deadline if keepalive = 0
	if keepalive > 0 {
		expiry = time.Now().Add(time.Duration(keepalive+(keepalive/2)) * time.Second) // [MQTT-3.1.2-22]
	}

	if cl.Net.Conn != nil {
		if cl.ops.options.OnDemandWriteTimeout > 0 {
			return expiry, cl.Net.Conn.SetReadDeadline(expiry)
		}
		_ = cl.Net.Conn.SetDeadline(expiry) // [MQTT-3.1.2-22]
	}
	return expiry, nil
}

// NextPacketID returns the next available (unused) packet id for the client.
// If no unused packet ids are available, an error is returned and the client
// should be disconnected.
func (cl *Client) NextPacketID() (i uint32, err error) {
	cl.State.packetIDMu.Lock()
	defer cl.State.packetIDMu.Unlock()

	i = atomic.LoadUint32(&cl.State.packetID)
	started := i
	overflowed := false
	for {
		if overflowed && i == started {
			return 0, packets.ErrQuotaExceeded
		}

		if i >= cl.ops.options.Capabilities.maximumPacketID {
			overflowed = true
			i = 0
			continue
		}

		i++

		if _, ok := cl.State.Inflight.Get(uint16(i)); !ok {
			atomic.StoreUint32(&cl.State.packetID, i)
			return i, nil
		}
	}
}

// ResendInflightMessages attempts to resend any pending inflight messages to connected clients.
func (cl *Client) ResendInflightMessages(force bool) error {
	for _, table := range []*Inflight{cl.State.Inflight, cl.State.Inbound} {
		for _, tk := range table.GetAll(false) {
			if tk.FixedHeader.Type == packets.Publish {
				tk.FixedHeader.Dup = true // [MQTT-3.3.1-1] [MQTT-3.3.1-3]
			}

			cl.ops.hooks.OnQosPublish(cl, tk, tk.Created, 0)
			err := cl.WritePacket(tk)
			if err != nil {
				return err
			}

			if tk.FixedHeader.Type == packets.Puback || tk.FixedHeader.Type == packets.Pubcomp {
				if ok := table.Delete(tk.PacketID); ok {
					cl.ops.hooks.OnQosComplete(cl, tk)
					atomic.AddInt64(&cl.ops.info.Inflight, -1)
				}
			}
		}
	}
	return nil
}

// ClearInflights deletes all inflight messages for the client, e.g. for a disconnected user with a clean session.
func (cl *Client) ClearInflights() {
	for _, table := range []*Inflight{cl.State.Inflight, cl.State.Inbound} {
		for _, tk := range table.GetAll(false) {
			if ok := table.Delete(tk.PacketID); ok {
				cl.ops.hooks.OnQosDropped(cl, tk)
				atomic.AddInt64(&cl.ops.info.Inflight, -1)
			}
		}
	}
}

// ClearExpiredInflights deletes any inflight messages which have expired.
func (cl *Client) ClearExpiredInflights(now, maximumExpiry int64) []uint16 {
	deleted := []uint16{}
	for _, table := range []*Inflight{cl.State.Inflight, cl.State.Inbound} {
		for _, tk := range table.GetAll(false) {
			expired := tk.ProtocolVersion == 5 && tk.Expiry > 0 && tk.Expiry < now // [MQTT-3.3.2-5]

			// If the maximum message expiry interval is set (greater than 0), and the message
			// retention period exceeds the maximum expiry, the message will be forcibly removed.
			enforced := maximumExpiry > 0 && now-tk.Created > maximumExpiry

			if expired || enforced {
				if ok := table.Delete(tk.PacketID); ok {
					cl.ops.hooks.OnQosDropped(cl, tk)
					atomic.AddInt64(&cl.ops.info.Inflight, -1)
					deleted = append(deleted, tk.PacketID)
				}
			}
		}
	}
	return deleted
}

// Read reads incoming packets from the connected client and transforms them into
// packets to be handled by the packetHandler.
func (cl *Client) Read(packetHandler ReadFn) error {
	return cl.read(nil, packetHandler)
}

// 服务端直接分派，避免在读循环与处理函数之间再复制整包。只有读失败才转换为协议断开原因。
func (cl *Client) read(s *Server, custom ReadFn) error {
	var err error
	for {
		if cl.Closed() {
			// 异步写失败可能发生在处理两帧之间，不能当成正常断开并丢失遗嘱。
			if end := cl.State.writeEnd.Load(); end != nil && !end.disconnect {
				return end.cause
			}
			return nil
		}

		var deadline time.Time
		deadline, err = cl.refreshDeadline(cl.State.Keepalive)
		if err != nil {
			break
		}
		fh := new(packets.FixedHeader)
		err = cl.ReadFixedHeader(fh)
		if err != nil {
			break
		}

		var handled bool
		if s != nil && s.reads != nil {
			handled, err = s.runPacket(cl, *fh, deadline)
		} else {
			handled, err = cl.readOne(fh, s, custom, deadline)
		}
		if err != nil {
			if handled {
				return err
			}
			break
		}
	}
	if s == nil {
		return err
	}
	return s.readError(cl, err)
}

func (s *Server) runPacket(cl *Client, fh packets.FixedHeader, deadline time.Time) (bool, error) {
	return s.reads.run(readJobInput{fn: readFrame, server: s, client: cl, header: fh, deadline: deadline})
}

// 只有所有读钩子都同意时才省去空心跳的解码与读回调。
// 编码、写时限、断开保护、发送和处理完成钩子与暂存投递仍走原路径。
func (cl *Client) skipPingReadHooks() bool {
	for _, hook := range cl.ops.hooks.GetAll() {
		if hook.Provides(OnPacketRead) {
			h, ok := hook.(interface{ SkipPingRead(*Client) bool })
			if !ok || !h.SkipPingRead(cl) {
				return false
			}
		}
	}
	return true
}

// 接入适配器可在分配正文前施加背压。QoS0 沿用独立的非阻塞路径。
type publishAdmission interface {
	BeforePublish(context.Context, int, time.Time) error
	AfterPublish()
}

func (cl *Client) readOne(fh *packets.FixedHeader, s *Server, custom ReadFn, deadline time.Time) (bool, error) {
	if s != nil && fh.Type == packets.Pingreq && fh.Remaining == 0 && cl.skipPingReadHooks() {
		atomic.AddInt64(&cl.ops.info.PacketsReceived, 1)
		return true, s.replyPing(cl)
	}
	if fh.Type == packets.Publish && fh.Qos > 0 {
		if guard, ok := cl.Net.Conn.(publishAdmission); ok {
			if err := guard.BeforePublish(cl.State.open, fh.Remaining, deadline); err != nil {
				return false, err
			}
			defer guard.AfterPublish()
		}
	}
	pk, err := cl.ReadPacket(fh)
	if err != nil {
		return false, err
	}
	if s != nil {
		return true, s.receivePacket(cl, pk)
	}
	return true, custom(cl, pk)
}

// Stop instructs the client to shut down all processing goroutines and disconnect.
func (cl *Client) Stop(err error) {
	cl.State.endOnce.Do(func() {
		demand := cl.ops != nil && cl.ops.options != nil && cl.ops.options.OnDemandWriteTimeout > 0
		if demand {
			// 断开计时器必须先中止网络写，不能等到投递者交还 publishMu。
			cl.State.cancelOpen()
			if end := cl.State.writeEnd.Load(); end != nil {
				err = end.cause
			}
		}

		if cl.Net.Conn != nil {
			_ = cl.Net.Conn.Close() // omit close error
		}

		if err != nil {
			cl.State.stopCause.Store(err)
		}

		if demand {
			cl.discardPending()
		} else if cl.State.cancelOpen != nil {
			cl.State.cancelOpen()
		}

		atomic.StoreInt64(&cl.State.disconnected, time.Now().Unix())
	})
}

// StopCause returns the reason the client connection was stopped, if any.
func (cl *Client) StopCause() error {
	if cl.State.stopCause.Load() == nil {
		return nil
	}
	return cl.State.stopCause.Load().(error)
}

// StopTime returns the the time the client disconnected in unix time, else zero.
func (cl *Client) StopTime() int64 {
	return atomic.LoadInt64(&cl.State.disconnected)
}

// Closed returns true if client connection is closed.
func (cl *Client) Closed() bool {
	return cl.State.open == nil || cl.State.open.Err() != nil || cl.State.writeEnd.Load() != nil
}

func (cl *Client) IsTakenOver() bool {
	return cl.State.isTakenOver.Load()
}

// ReadFixedHeader reads in the values of the next packet's fixed header.
func (cl *Client) ReadFixedHeader(fh *packets.FixedHeader) error {
	if cl.Net.bconn == nil {
		return ErrConnectionClosed
	}

	b, err := cl.Net.bconn.ReadByte()
	if err != nil {
		return err
	}

	err = fh.Decode(b)
	if err != nil {
		return err
	}

	var bu int
	fh.Remaining, bu, err = packets.DecodeLength(cl.Net.bconn)
	if err != nil {
		return err
	}

	if cl.ops.options.Capabilities.MaximumPacketSize > 0 && uint32(fh.Remaining+1+bu) > cl.ops.options.Capabilities.MaximumPacketSize {
		return packets.ErrPacketTooLarge // [MQTT-3.2.2-15]
	}

	atomic.AddInt64(&cl.ops.info.BytesReceived, int64(bu+1))
	return nil
}

// ReadPacket reads the remaining buffer into an MQTT packet.
func (cl *Client) ReadPacket(fh *packets.FixedHeader) (pk packets.Packet, err error) {
	atomic.AddInt64(&cl.ops.info.PacketsReceived, 1)

	pk.ProtocolVersion = cl.Properties.ProtocolVersion // inherit client protocol version for decoding
	pk.FixedHeader = *fh
	// 每条报文独占缓冲区，解码后的载荷可由异步发布者继续持有。
	px := make([]byte, pk.FixedHeader.Remaining)
	n, err := io.ReadFull(cl.Net.bconn, px)
	if err != nil {
		return pk, err
	}

	atomic.AddInt64(&cl.ops.info.BytesReceived, int64(n))

	switch pk.FixedHeader.Type {
	case packets.Connect:
		err = pk.ConnectDecode(px)
	case packets.Disconnect:
		err = pk.DisconnectDecode(px)
	case packets.Connack:
		err = pk.ConnackDecode(px)
	case packets.Publish:
		err = pk.PublishDecode(px)
		if err == nil {
			atomic.AddInt64(&cl.ops.info.MessagesReceived, 1)
		}
	case packets.Puback:
		err = pk.PubackDecode(px)
	case packets.Pubrec:
		err = pk.PubrecDecode(px)
	case packets.Pubrel:
		err = pk.PubrelDecode(px)
	case packets.Pubcomp:
		err = pk.PubcompDecode(px)
	case packets.Subscribe:
		err = pk.SubscribeDecode(px)
	case packets.Suback:
		err = pk.SubackDecode(px)
	case packets.Unsubscribe:
		err = pk.UnsubscribeDecode(px)
	case packets.Unsuback:
		err = pk.UnsubackDecode(px)
	case packets.Pingreq:
	case packets.Pingresp:
	case packets.Auth:
		err = pk.AuthDecode(px)
	default:
		err = fmt.Errorf("invalid packet type; %v", pk.FixedHeader.Type)
	}

	if err != nil {
		return pk, err
	}

	pk, err = cl.ops.hooks.OnPacketRead(cl, pk)
	return
}

// WritePacket encodes and writes a packet to the client.
func (cl *Client) WritePacket(pk packets.Packet) error {
	if cl.Closed() {
		return ErrConnectionClosed
	}

	if cl.Net.Conn == nil {
		return nil
	}

	if pk.Expiry > 0 {
		expiry := pk.Expiry - time.Now().Unix()
		if expiry < 1 {
			expiry = 1
		}
		pk.Properties.MessageExpiryInterval = uint32(expiry) // [MQTT-3.3.2-6]
	}

	pk.ProtocolVersion = cl.Properties.ProtocolVersion
	if pk.Mods.MaxSize == 0 { // NB we use this statement to embed client packet sizes in tests
		pk.Mods.MaxSize = cl.Properties.Props.MaximumPacketSize
	}

	if cl.Properties.Props.RequestProblemInfoFlag && cl.Properties.Props.RequestProblemInfo == 0x0 {
		pk.Mods.DisallowProblemInfo = true // [MQTT-3.1.2-29] strict, no problem info on any packet if set
	}

	if pk.FixedHeader.Type != packets.Connack || cl.Properties.Props.RequestResponseInfo == 0x1 || cl.ops.options.Capabilities.Compatibilities.AlwaysReturnResponseInfo {
		pk.Mods.AllowResponseInfo = true // [MQTT-3.1.2-28] we need to know which properties we can encode
	}

	pk = cl.ops.hooks.OnPacketEncode(cl, pk)

	var err error
	var payload []byte
	buf := new(bytes.Buffer)
	switch pk.FixedHeader.Type {
	case packets.Connect:
		err = pk.ConnectEncode(buf)
	case packets.Connack:
		err = pk.ConnackEncode(buf)
	case packets.Publish:
		// 小包一次写完。大包分开发送，慢连接只保留报文头和原只读正文。
		if pk.OutboundLease != nil && len(pk.Payload) > 1024 && cl.ops.options.OnDemandWriteTimeout > 0 {
			payload = pk.Payload
			err = pk.PublishHeaderEncode(buf)
		} else {
			err = pk.PublishEncode(buf)
		}
	case packets.Puback:
		err = pk.PubackEncode(buf)
	case packets.Pubrec:
		err = pk.PubrecEncode(buf)
	case packets.Pubrel:
		err = pk.PubrelEncode(buf)
	case packets.Pubcomp:
		err = pk.PubcompEncode(buf)
	case packets.Subscribe:
		err = pk.SubscribeEncode(buf)
	case packets.Suback:
		err = pk.SubackEncode(buf)
	case packets.Unsubscribe:
		err = pk.UnsubscribeEncode(buf)
	case packets.Unsuback:
		err = pk.UnsubackEncode(buf)
	case packets.Pingreq:
		err = pk.PingreqEncode(buf)
	case packets.Pingresp:
		buf = bytes.NewBuffer(make([]byte, 0, 2))
		err = pk.PingrespEncode(buf)
	case packets.Disconnect:
		err = pk.DisconnectEncode(buf)
	case packets.Auth:
		err = pk.AuthEncode(buf)
	default:
		err = fmt.Errorf("%w: %v", packets.ErrNoValidPacketAvailable, pk.FixedHeader.Type)
	}
	if err != nil {
		return err
	}

	if pk.Mods.MaxSize > 0 && uint64(buf.Len()+len(payload)) > uint64(pk.Mods.MaxSize) {
		return packets.ErrPacketTooLarge // [MQTT-3.1.2-24] [MQTT-3.1.2-25]
	}

	n, err := func() (int64, error) {
		cl.Lock()
		defer cl.Unlock()
		if timeout := cl.ops.options.OnDemandWriteTimeout; timeout > 0 {
			if cl.Closed() {
				return 0, ErrConnectionClosed
			}
			keepDeadline := pk.FixedHeader.Type == packets.Disconnect || pk.FixedHeader.Type == packets.Connack && pk.ReasonCode == 0
			n, err := cl.writeTimed(buf, payload, timeout, keepDeadline)
			if err != nil {
				cl.failWrite(err)
			} else if pk.FixedHeader.Type == packets.Disconnect {
				cl.finishDisconnect(&pk)
			}
			return n, err
		}
		// 即将关闭连接的 DISCONNECT 不能留在写缓冲区。
		if pk.FixedHeader.Type == packets.Disconnect || len(cl.State.outbound) == 0 {
			if cl.Net.outbuf == nil {
				return buf.WriteTo(cl.Net.Conn)
			}

			// first write to buffer, then flush buffer
			n, _ := cl.Net.outbuf.Write(buf.Bytes()) // will always be successful
			err = cl.flushOutbuf()
			return int64(n), err
		}

		// there are more writes in the queue
		if cl.Net.outbuf == nil {
			if buf.Len() >= cl.ops.options.ClientNetWriteBufferSize {
				return buf.WriteTo(cl.Net.Conn)
			}
			cl.Net.outbuf = new(bytes.Buffer)
		}

		n, _ := cl.Net.outbuf.Write(buf.Bytes()) // will always be successful
		if cl.Net.outbuf.Len() < cl.ops.options.ClientNetWriteBufferSize {
			return int64(n), nil
		}

		err = cl.flushOutbuf()
		return int64(n), err
	}()
	if err != nil {
		if end := cl.State.writeEnd.Load(); end != nil && !end.disconnect {
			cl.Stop(err)
		}
		return err
	}

	atomic.AddInt64(&cl.ops.info.BytesSent, n)
	atomic.AddInt64(&cl.ops.info.PacketsSent, 1)
	if pk.FixedHeader.Type == packets.Publish {
		atomic.AddInt64(&cl.ops.info.MessagesSent, 1)
	}

	cl.ops.hooks.OnPacketSent(cl, pk, buf.Bytes())

	return err
}

func (cl *Client) flushOutbuf() (err error) {
	if cl.Net.outbuf == nil {
		return
	}

	_, err = cl.Net.outbuf.WriteTo(cl.Net.Conn)
	if err == nil {
		cl.Net.outbuf = nil
	}
	return
}
