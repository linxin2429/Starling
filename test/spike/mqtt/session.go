package mqttspike

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"

	mqtt "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/packets"
	"google.golang.org/protobuf/types/known/structpb"

	iotlog "github.com/linxin2429/Starling/pkg/log"
	"github.com/linxin2429/Starling/pkg/mq"
)

// 踢线请求的处理结果（踢线应答中的 result 字段）。
const (
	KickResultKicked    = "kicked"     // 断开或标记了 epoch 更小的本地会话
	KickResultNoSession = "no_session" // 本节点没有该 ClientId 的旧会话
)

// errSuperseded 表示 Lua CAS 写入失败：注册表中已有更大的 epoch，本次连接已被更新的连接取代。
var errSuperseded = errors.New("mqttspike: 会话已被更新的连接取代")

// localSession 是本节点上的一个连接会话。
type localSession struct {
	id      Identity
	epoch   int64
	mochiID string // 改写后的 mochi 客户端 ID：{clientId}#{epoch}，节点内唯一

	deliveryMu  sync.Mutex // 同一会话的投递顺序
	mu          sync.Mutex
	pending     map[uint16]string // 在途报文标识符到下行 mid，受 mu 保护
	cl          *mqtt.Client
	claimed     bool // Lua CAS 写入成功
	established bool // CONNACK 已发送（OnSessionEstablished 已执行）
	superseded  bool // 已被更大的 epoch 取代（踢线或对账）
}

func (s *localSession) outstanding() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.pending)
}

// snapshot 返回会话的可变状态。
func (s *localSession) snapshot() (cl *mqtt.Client, claimed, established, superseded bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cl, s.claimed, s.established, s.superseded
}

// isSuperseded 判断会话是否已被更大的 epoch 取代。
func (s *localSession) isSuperseded() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.superseded
}

// sessionTable 是本节点的会话表：按 ClientId 与 epoch 索引，并按 mochi 客户端 ID 索引。
type sessionTable struct {
	mu       sync.Mutex
	byClient map[string]map[int64]*localSession
	byMochi  map[string]*localSession
}

func newSessionTable() *sessionTable {
	return &sessionTable{byClient: map[string]map[int64]*localSession{}, byMochi: map[string]*localSession{}}
}

func (t *sessionTable) add(s *localSession) {
	t.mu.Lock()
	defer t.mu.Unlock()
	m := t.byClient[s.id.ClientID]
	if m == nil {
		m = map[int64]*localSession{}
		t.byClient[s.id.ClientID] = m
	}
	m[s.epoch] = s
	t.byMochi[s.mochiID] = s
}

func (t *sessionTable) remove(s *localSession) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if m := t.byClient[s.id.ClientID]; m != nil {
		delete(m, s.epoch)
		if len(m) == 0 {
			delete(t.byClient, s.id.ClientID)
		}
	}
	if t.byMochi[s.mochiID] == s {
		delete(t.byMochi, s.mochiID)
	}
}

func (t *sessionTable) byMochiID(id string) *localSession {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.byMochi[id]
}

// older 返回该 ClientId 下 epoch 小于 epoch 的全部本地会话。
func (t *sessionTable) older(clientID string, epoch int64) []*localSession {
	t.mu.Lock()
	defer t.mu.Unlock()
	var out []*localSession
	for e, s := range t.byClient[clientID] {
		if e < epoch {
			out = append(out, s)
		}
	}
	return out
}

// latest 返回该 ClientId 下 epoch 最大的已建立会话。
func (t *sessionTable) latest(clientID string) *localSession {
	t.mu.Lock()
	m := t.byClient[clientID]
	list := make([]*localSession, 0, len(m))
	for _, s := range m {
		list = append(list, s)
	}
	t.mu.Unlock()
	var best *localSession
	for _, s := range list {
		_, _, est, sup := s.snapshot()
		if est && !sup && (best == nil || s.epoch > best.epoch) {
			best = s
		}
	}
	return best
}

func (t *sessionTable) all() []*localSession {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]*localSession, 0, len(t.byMochi))
	for _, s := range t.byMochi {
		out = append(out, s)
	}
	return out
}

// LocalSession 是本节点会话的只读视图（测试与管理接口使用）。
type LocalSession struct {
	ClientID    string
	Epoch       int64
	Established bool
	Superseded  bool
}

// Sessions 返回本节点全部会话的快照。
func (n *Node) Sessions() []LocalSession {
	list := n.sessions.all()
	out := make([]LocalSession, 0, len(list))
	for _, s := range list {
		_, _, est, sup := s.snapshot()
		out = append(out, LocalSession{ClientID: s.id.ClientID, Epoch: s.epoch, Established: est, Superseded: sup})
	}
	return out
}

// register 在 CONNECT 时登记会话：INCR 生成 epoch → 本地登记（待定）→ Lua CAS 写入注册表 →
// 踢掉旧会话（本节点直接断开，其他节点经 iot.node.{node}.ctl）→ 把 mochi 客户端 ID 改写为连接级唯一 ID。
// 返回非 nil 错误时已向客户端写出 CONNACK 拒绝。
func (n *Node) register(ctx context.Context, cl *mqtt.Client, id Identity) error {
	epoch, err := n.reg.NextEpoch(ctx, id.ClientID)
	if err != nil {
		n.log.WarnContext(ctx, "生成 epoch 失败", slog.String("client", id.ClientID), iotlog.Err(err))
		return n.refuse(cl, packets.ErrServerUnavailable)
	}
	s := &localSession{id: id, epoch: epoch, mochiID: id.ClientID + "#" + strconv.FormatInt(epoch, 10), cl: cl}
	// 先登记再写注册表：写入成功后、连接建立前到达的踢线请求也能找到这个会话。
	n.sessions.add(s)
	res, err := n.reg.Claim(ctx, Session{ClientID: id.ClientID, Node: n.cfg.Node, Epoch: epoch, Conn: s.mochiID})
	if err != nil {
		n.sessions.remove(s)
		n.log.WarnContext(ctx, "写入会话失败", slog.String("client", id.ClientID), iotlog.Err(err))
		return n.refuse(cl, packets.ErrServerUnavailable)
	}
	if !res.Won {
		n.sessions.remove(s)
		n.stats.superseded.Add(1)
		n.log.InfoContext(ctx, "连接已被更新的 epoch 取代，拒绝", slog.String("client", id.ClientID),
			slog.Int64("epoch", epoch), slog.Int64("current_epoch", res.PrevEpoch))
		if err := n.refuse(cl, packets.ErrServerUnavailable); err != nil {
			return fmt.Errorf("%w: %w", errSuperseded, err)
		}
		return errSuperseded
	}
	s.mu.Lock()
	s.claimed = true
	s.mu.Unlock()
	if res.PrevNode != "" {
		n.takeover(ctx, id.ClientID, res.PrevNode, epoch)
	}
	// 连接级唯一的 mochi ID：同一 ClientId 的多个连接在 mochi 内互不接管，接管统一由注册表与踢线决定。
	cl.ID = s.mochiID
	// 会话不跨连接保持（设计文档 §5.7）：3.1.1 的 cleanSession=0 按 1 处理，5.0 的 Session Expiry 改写为 0。
	cl.Properties.Clean = true
	cl.Properties.Props.SessionExpiryInterval = 0
	return nil
}

// refuse 写出 CONNACK 拒绝并返回对应的原因码（作为 OnConnect 的错误，mochi 随后关闭连接）。
func (n *Node) refuse(cl *mqtt.Client, code packets.Code) error {
	if err := n.srv.SendConnack(cl, code, false, nil); err != nil {
		return fmt.Errorf("%w: 写 CONNACK: %w", code, err)
	}
	return code
}

// takeover 踢掉 epoch 更小的旧会话。
func (n *Node) takeover(ctx context.Context, clientID, prevNode string, epoch int64) {
	if prevNode == n.cfg.Node {
		n.kickLocal(clientID, epoch)
		return
	}
	n.stats.kicksSent.Add(1)
	result, err := n.kickRemote(ctx, prevNode, clientID, epoch)
	if err != nil {
		// 踢线指令是至多一次的 core 消息：失败时不阻塞上线，由旧节点的上线复核或周期对账兜底。
		n.stats.kicksFailed.Add(1)
		n.log.WarnContext(ctx, "跨节点踢线失败", slog.String("client", clientID), slog.String("to", prevNode),
			iotlog.Err(err))
		return
	}
	n.log.DebugContext(ctx, "跨节点踢线完成", slog.String("client", clientID), slog.String("to", prevNode),
		slog.String("result", result))
}

// kickRemote 向旧节点发送踢线请求并等待应答。
func (n *Node) kickRemote(ctx context.Context, node, clientID string, epoch int64) (string, error) {
	body, err := structpb.NewStruct(map[string]any{
		"client_id": clientID, "epoch": strconv.FormatInt(epoch, 10),
		"from": n.cfg.Node,
	})
	if err != nil {
		return "", fmt.Errorf("mqttspike: 构造踢线请求: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, n.cfg.KickTimeout)
	defer cancel()
	resp, err := n.pub.Request(ctx, mq.Event{Subject: mq.NodeControlSubject(node), Type: typeTakeover, Payload: body})
	if err != nil {
		return "", err
	}
	var out structpb.Struct
	if err := resp.Unmarshal(&out); err != nil {
		return "", fmt.Errorf("mqttspike: 解析踢线应答: %w", err)
	}
	return out.GetFields()["result"].GetStringValue(), nil
}

// handleControl 处理 iot.node.{node}.ctl 上的踢线请求。
func (n *Node) handleControl(ctx context.Context, m *mq.Message) {
	n.stats.kicksReceived.Add(1)
	var req structpb.Struct
	if err := m.Unmarshal(&req); err != nil {
		n.log.WarnContext(ctx, "非法的节点控制消息", iotlog.Err(err))
		return
	}
	f := req.GetFields()
	epoch, err := strconv.ParseInt(f["epoch"].GetStringValue(), 10, 64)
	if err != nil {
		n.log.WarnContext(ctx, "节点控制消息的 epoch 非法", iotlog.Err(err))
		return
	}
	result := KickResultNoSession
	if n.kickLocal(f["client_id"].GetStringValue(), epoch) > 0 {
		result = KickResultKicked
	}
	reply, err := structpb.NewStruct(map[string]any{"result": result, "node": n.cfg.Node})
	if err != nil {
		n.log.WarnContext(ctx, "构造踢线应答失败", iotlog.Err(err))
		return
	}
	if m.Reply == "" {
		return
	}
	if err := n.pub.Reply(ctx, m, mq.Event{Type: typeTakeoverResult, Payload: reply}); err != nil {
		n.log.WarnContext(ctx, "发送踢线应答失败", iotlog.Err(err))
	}
}

// kickLocal 把 epoch 更小的本地会话标记为已取代，已建立的连接立即以 0x8E 断开；返回处理的会话数。
// 尚未建立的连接在 OnSessionEstablished 中检查标记后自行断开。
func (n *Node) kickLocal(clientID string, epoch int64) int {
	victims := n.sessions.older(clientID, epoch)
	for _, s := range victims {
		s.mu.Lock()
		s.superseded = true
		cl, est := s.cl, s.established
		s.mu.Unlock()
		if est && cl != nil {
			n.stats.kicked.Add(1)
			n.disconnect(cl, packets.ErrSessionTakenOver)
		}
	}
	return len(victims)
}

// established 在 CONNACK 之后执行：被取代的连接立即断开；否则复核注册表，epoch 已变化时同样断开。
func (n *Node) established(cl *mqtt.Client) {
	s := n.sessions.byMochiID(cl.ID)
	if s == nil {
		return
	}
	s.mu.Lock()
	sup := s.superseded
	s.established = !sup
	s.mu.Unlock()
	if sup {
		n.stats.kicked.Add(1)
		n.disconnect(cl, packets.ErrSessionTakenOver)
		return
	}
	ctx, cancel := n.opContext(n.cfg.KickTimeout)
	defer cancel()
	cur, ok, err := n.reg.Get(ctx, s.id.ClientID)
	if err != nil {
		n.log.WarnContext(ctx, "上线复核失败，留待周期对账", slog.String("client", s.id.ClientID), iotlog.Err(err))
		return
	}
	if !ok || cur.Epoch != s.epoch {
		n.stats.reconciled.Add(1)
		s.mu.Lock()
		s.superseded = true
		s.mu.Unlock()
		n.disconnect(cl, packets.ErrSessionTakenOver)
	}
}

// disconnected 在连接断开后执行：移除本地会话并以 Lua CAS 删除自己的注册表会话。
func (n *Node) disconnected(cl *mqtt.Client) {
	s := n.sessions.byMochiID(cl.ID)
	if s == nil || s.cl != cl {
		return
	}
	ctx, cancel := n.opContext(n.cfg.KickTimeout)
	defer cancel()
	n.forget(ctx, s)
}

// forget 移除本地会话，并删除注册表中仍属于该 epoch 的会话。
func (n *Node) forget(ctx context.Context, s *localSession) {
	s.deliveryMu.Lock()
	n.sessions.remove(s)
	s.deliveryMu.Unlock()
	n.pipes.drop(s.mochiID)
	if _, err := n.reg.Release(ctx, s.id.ClientID, s.epoch); err != nil {
		// 删除失败会留下指向已断开连接的会话：由节点租约过期后的 leader 回收（P2），这里只记录。
		n.log.WarnContext(ctx, "删除会话失败", slog.String("client", s.id.ClientID), iotlog.Err(err))
	}
}

// disconnect 主动断开连接：MQTT 5 发送带原因码的 DISCONNECT，MQTT 3.1.1 直接关闭（协议规范 11.7 节）。
func (n *Node) disconnect(cl *mqtt.Client, code packets.Code) {
	if cl.Properties.ProtocolVersion >= 5 {
		_ = n.srv.DisconnectClient(cl, code) // 返回值是原因码本身或写失败（连接已断开）
		return
	}
	cl.Stop(code)
}

// Reconcile 仅用于原型，注册表中条目缺失、节点或 epoch 不一致均断开。
// P2 connector 遵循 ADR-0020 约定 4，在条目缺失或 epoch 回退时还须核对计数器并尝试补登记。
// 连接已关闭但仍登记的会话（例如 CONNACK 写失败、mochi 未回调 OnDisconnect）被清理。
func (n *Node) Reconcile(ctx context.Context) error {
	list := n.sessions.all()
	if len(list) == 0 {
		return nil
	}
	ids := make([]string, len(list))
	for i, s := range list {
		ids[i] = s.id.ClientID
	}
	regs, err := n.reg.GetMany(ctx, ids)
	if err != nil {
		return err
	}
	for i, s := range list {
		cl, claimed, est, sup := s.snapshot()
		switch {
		case !claimed:
			continue // 尚未写入注册表的连接（正在 CONNECT）
		case cl != nil && cl.Closed():
			n.stats.reconciled.Add(1)
			n.forget(ctx, s)
		case !sup && (regs[i].Node != n.cfg.Node || regs[i].Epoch != s.epoch):
			n.stats.reconciled.Add(1)
			s.mu.Lock()
			s.superseded = true
			s.mu.Unlock()
			if est && cl != nil {
				n.disconnect(cl, packets.ErrSessionTakenOver)
			}
		}
	}
	return nil
}
