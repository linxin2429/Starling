package gb28181

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/emiago/sipgo"
	"github.com/emiago/sipgo/sip"
)

// 点播错误。
var (
	// ErrBadAnswer 表示设备的应答 SDP 不可用。
	ErrBadAnswer = errors.New("gb28181: bad sdp answer")
	// ErrHungUp 表示点播建立过程中设备已经挂断。
	ErrHungUp = errors.New("gb28181: device hung up during setup")
)

// cleanupTimeout 是失败回滚时关闭收流端口、发送 BYE 的超时。
const cleanupTimeout = 5 * time.Second

// PlaySession 是一路实时点播。
type PlaySession struct {
	DeviceID  string
	ChannelID string
	Mode      PlayMode
	// SSRC 是十进制 SSRC（以设备应答为准）。
	SSRC string
	// StreamID 是主 ZLM 上的流 ID（app 为 rtp）。
	StreamID string
	Offer    SDP
	Answer   SDP
	// InviteToAck 是从发送 INVITE 到发出 ACK 的耗时。
	InviteToAck time.Duration

	callID string
	// source、transport 是发起点播时设备的注册信令源地址与传输协议，用于校验设备发来的 BYE。
	source    string
	transport string
	dialog    *sipgo.DialogClientSession
	platform  *Platform
	stopOnce  sync.Once
	stopErr   error
}

// Play 发起实时点播：分配 SSRC → 打开收流端口 → INVITE → ACK →（TCP 主动模式）连接设备媒体端口。
// 任一步失败都会回滚已分配的资源。
func (p *Platform) Play(ctx context.Context, deviceID, channelID string, mode PlayMode) (*PlaySession, error) {
	dev, ok := p.Device(deviceID)
	if !ok {
		return nil, ErrDeviceOffline
	}
	if err := ValidateID(channelID); err != nil {
		return nil, err
	}
	ssrcStr, err := NewSSRC(false, p.cfg.Realm, p.ssrcSeq.Add(1))
	if err != nil {
		return nil, err
	}
	ssrc, err := ParseSSRC(ssrcStr)
	if err != nil {
		return nil, err
	}
	sess := &PlaySession{
		DeviceID: deviceID, ChannelID: channelID, Mode: mode, SSRC: ssrcStr,
		StreamID: StreamIDFromSSRC(ssrc), platform: p, source: dev.Source, transport: dev.Transport,
	}
	port, err := p.cfg.Media.OpenRTPServer(ctx, sess.StreamID, ssrc, mode)
	if err != nil {
		return nil, fmt.Errorf("gb28181: open rtp server: %w", err)
	}
	if err := p.invite(ctx, dev, sess, port); err != nil {
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
		defer cancel()
		return nil, errors.Join(err, p.cfg.Media.CloseRTPServer(cctx, sess.StreamID))
	}
	return sess, nil
}

func (p *Platform) invite(ctx context.Context, dev RegisteredDevice, sess *PlaySession, port int) error {
	transport, setup := sess.Mode.offer()
	sess.Offer = SDP{
		Origin: p.cfg.ID, SessionName: SessionPlay, IP: p.cfg.MediaIP, Port: port, Transport: transport,
		Setup: setup, Direction: DirectionRecvOnly, RTPMaps: DefaultPSRTPMaps(), SSRC: sess.SSRC,
	}
	req := newRequest(sip.INVITE, p.cfg.ID, sess.ChannelID, p.cfg.Realm, dev.Source, dev.Transport)
	// Subject：媒体流发送者编码:发送端序列号,接收者编码:接收端序列号（GB/T 28181 §8.1.1）。
	req.AppendHeader(sip.NewHeader("Subject", fmt.Sprintf("%s:%s,%s:0", sess.ChannelID, sess.SSRC, p.cfg.ID)))
	setBody(req, "APPLICATION/SDP", sess.Offer.Marshal())

	start := p.cfg.Clock.Now()
	dlg, err := p.ep.dialogUA(p.cfg.ID, dev.Transport).WriteInvite(ctx, req)
	if err != nil {
		return fmt.Errorf("gb28181: send invite: %w", err)
	}
	if err := dlg.WaitAnswer(ctx, sipgo.AnswerOptions{}); err != nil {
		return fmt.Errorf("gb28181: wait invite answer: %w", err)
	}
	// 先登记再 ACK：设备可能在收到 ACK 后立即因发流失败而 BYE，登记晚于 ACK 会导致 BYE 找不到会话（481）。
	sess.dialog, sess.callID = dlg, callID(dlg.InviteRequest)
	p.mu.Lock()
	p.plays[sess.callID] = sess
	p.mu.Unlock()
	if err := dlg.Ack(ctx); err != nil {
		p.forgetPlay(sess)
		return fmt.Errorf("gb28181: send ack: %w", err)
	}
	sess.InviteToAck = p.cfg.Clock.Since(start)
	if err := p.applyAnswer(ctx, sess, dlg.InviteResponse.Body()); err != nil {
		p.forgetPlay(sess)
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
		defer cancel()
		return errors.Join(err, dlg.Bye(cctx))
	}
	p.mu.Lock()
	alive := p.plays[sess.callID] == sess
	p.mu.Unlock()
	if !alive {
		return ErrHungUp
	}
	return nil
}

// forgetPlay 从进行中的点播中移除会话。
func (p *Platform) forgetPlay(sess *PlaySession) {
	p.mu.Lock()
	if p.plays[sess.callID] == sess {
		delete(p.plays, sess.callID)
	}
	p.mu.Unlock()
}

// applyAnswer 校验应答 SDP，处理 SSRC 变更，并在 TCP 主动模式下让媒体服务连接设备。
func (p *Platform) applyAnswer(ctx context.Context, sess *PlaySession, body []byte) error {
	answer, err := ParseSDP(body)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrBadAnswer, err)
	}
	sess.Answer = answer
	if answer.SSRC != "" && answer.SSRC != sess.SSRC {
		// 部分设备不使用平台分配的 SSRC，以应答为准更新收流过滤。
		ssrc, err := ParseSSRC(answer.SSRC)
		if err != nil {
			return fmt.Errorf("%w: %w", ErrBadAnswer, err)
		}
		if err := p.cfg.Media.UpdateSSRC(ctx, sess.StreamID, ssrc); err != nil {
			return fmt.Errorf("gb28181: update ssrc: %w", err)
		}
		sess.SSRC = answer.SSRC
	}
	if sess.Mode != PlayTCPActive {
		return nil
	}
	if err := checkMediaTarget(answer); err != nil {
		return err
	}
	if err := p.cfg.Media.ConnectRTPServer(ctx, sess.StreamID, answer.IP, answer.Port); err != nil {
		return fmt.Errorf("gb28181: connect device media: %w", err)
	}
	return nil
}

// checkMediaTarget 校验 TCP 主动模式下设备给出的媒体地址。该地址来自设备，媒体服务会据此发起连接，
// 属于 SSRF 面：这里至少拒绝非 TCP、端口非法、未指定地址与组播地址；生产实现还应按 egress 策略
// 限制在设备所在网段（或与信令源地址一致）。
func checkMediaTarget(answer SDP) error {
	ip := net.ParseIP(answer.IP)
	switch {
	case answer.Transport != TransportTCP:
		return fmt.Errorf("%w: tcp-active answer must use TCP/RTP/AVP", ErrBadAnswer)
	case answer.Port <= 0 || answer.Port > 65535:
		return fmt.Errorf("%w: bad media port %d", ErrBadAnswer, answer.Port)
	case ip == nil || ip.IsUnspecified() || ip.IsMulticast():
		return fmt.Errorf("%w: bad media address %q", ErrBadAnswer, answer.IP)
	}
	return nil
}

// Stop 结束点播：发送 BYE 并关闭收流端口。重复调用返回第一次的结果。
func (s *PlaySession) Stop(ctx context.Context) error {
	s.stopOnce.Do(func() {
		byeErr := s.dialog.Bye(ctx)
		closeErr := s.platform.cfg.Media.CloseRTPServer(ctx, s.StreamID)
		s.platform.mu.Lock()
		delete(s.platform.plays, s.callID)
		s.platform.mu.Unlock()
		s.stopErr = errors.Join(byeErr, closeErr)
	})
	return s.stopErr
}

// handleBye 处理设备主动挂断：确认对话后关闭收流端口。
func (p *Platform) handleBye(req *sip.Request, tx sip.ServerTransaction) {
	id := callID(req)
	p.mu.Lock()
	sess := p.plays[id]
	p.mu.Unlock()
	if sess == nil {
		respond(p.log, tx, req, sip.StatusCallTransactionDoesNotExists, "Call/Transaction Does Not Exist")
		return
	}
	// 只接受来自该设备注册源地址的 BYE，防止知道 Call-ID 的第三方挂断点播。
	if !p.fromSource(sess.DeviceID, sess.source, sess.transport, req) {
		respond(p.log, tx, req, sip.StatusForbidden, "Forbidden")
		return
	}
	p.mu.Lock()
	if p.plays[id] != sess {
		p.mu.Unlock()
		respond(p.log, tx, req, sip.StatusCallTransactionDoesNotExists, "Call/Transaction Does Not Exist")
		return
	}
	delete(p.plays, id)
	p.mu.Unlock()
	if err := sess.dialog.ReadBye(req, tx); err != nil {
		p.log.Warn("read bye failed", slog.String("call_id", id), slog.Any("error", err))
	}
	ctx, cancel := context.WithTimeout(context.Background(), cleanupTimeout)
	defer cancel()
	sess.stopOnce.Do(func() { sess.stopErr = p.cfg.Media.CloseRTPServer(ctx, sess.StreamID) })
	if sess.stopErr != nil {
		p.log.Warn("close rtp server after device bye failed", slog.String("stream_id", sess.StreamID),
			slog.Any("error", sess.stopErr))
	}
}
