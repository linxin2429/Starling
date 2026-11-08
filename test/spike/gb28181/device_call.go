package gb28181

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/emiago/sipgo/sip"
)

// mediaPlan 是设备对一次邀请的媒体安排：应答 SDP 与 ACK 之后的发流动作。
type mediaPlan struct {
	answer SDP
	// start 在收到 ACK 后执行；为 nil 表示无需动作（被动发送，等平台连接）。
	start func(ctx context.Context) error
}

func (d *Device) hasChannel(id string) bool {
	for i := range d.cfg.Channels {
		if d.cfg.Channels[i].DeviceID == id {
			return true
		}
	}
	return false
}

func (d *Device) handleInvite(req *sip.Request, tx sip.ServerTransaction) {
	d.invites.Add(1)
	channel := req.Recipient.User
	if !d.hasChannel(channel) {
		respond(d.log, tx, req, sip.StatusNotFound, "Not Found")
		return
	}
	offer, err := ParseSDP(req.Body())
	if err != nil || offer.SSRC == "" {
		respond(d.log, tx, req, sip.StatusBadRequest, "Bad Request")
		return
	}
	ctx, cancel := context.WithTimeout(d.ctx, deviceOpTimeout)
	defer cancel()
	plan, err := d.planMedia(ctx, channel, offer)
	if err != nil {
		d.mediaErrors.Add(1)
		d.log.Warn("prepare media failed", slog.String("channel_id", channel), slog.Any("error", err))
		respond(d.log, tx, req, sip.StatusNotAcceptableHere, "Not Acceptable Here")
		return
	}
	dlg, err := d.ep.dialogUA(d.cfg.ID, req.Transport()).ReadInvite(req, tx)
	if err != nil {
		respond(d.log, tx, req, sip.StatusBadRequest, "Bad Request")
		return
	}
	id := callID(req)
	d.mu.Lock()
	d.calls[id] = &deviceCall{dlg: dlg, channel: channel, ssrc: plan.answer.SSRC}
	d.mu.Unlock()

	// RespondSDP 会阻塞到收到 ACK（或 64*T1 超时），因此 ACK 之后再开始发流，符合 GB/T 28181 §9.2.2。
	if err := dlg.RespondSDP(plan.answer.Marshal()); err != nil {
		d.log.Warn("answer invite failed", slog.String("call_id", id), slog.Any("error", err))
		d.dropCall(ctx, id)
		return
	}
	if plan.start == nil {
		return
	}
	if err := plan.start(ctx); err != nil {
		d.mediaErrors.Add(1)
		d.log.Warn("start media failed", slog.String("call_id", id), slog.Any("error", err))
		if err := dlg.Bye(ctx); err != nil {
			d.log.Warn("bye after media failure failed", slog.String("call_id", id), slog.Any("error", err))
		}
		d.dropCall(ctx, id)
	}
}

// planMedia 根据平台的邀请决定发流方式：
//   - UDP：绑定固定源端口，ACK 后发往 c=/m=；
//   - TCP 且平台 setup:passive（或未声明）：设备 setup:active，ACK 后主动连接平台（应答端口按 RFC 4145 填 9）；
//   - TCP 且平台 setup:active：设备 setup:passive，先在本端监听，应答中给出监听地址，等平台连接。
func (d *Device) planMedia(ctx context.Context, channel string, offer SDP) (mediaPlan, error) {
	ssrc := offer.SSRC
	if s := d.answerSSRC.Load(); s != nil && *s != "" {
		ssrc = *s
	}
	answer := SDP{
		Origin: d.cfg.ID, SessionName: offer.SessionName, IP: d.cfg.MediaIP, Transport: offer.Transport,
		Direction: DirectionSendOnly, RTPMaps: []RTPMap{{PayloadType: 96, Encoding: "PS", ClockRate: 90000}},
		SSRC: ssrc,
	}
	switch {
	case offer.Transport == TransportUDP:
		srcPort := d.nextMediaPort()
		answer.Port = srcPort
		return mediaPlan{answer: answer, start: func(ctx context.Context) error {
			return d.cfg.Media.Send(ctx, channel, ssrc, offer.IP, offer.Port, true, srcPort)
		}}, nil
	case offer.Setup == SetupActive:
		port, err := d.cfg.Media.Listen(ctx, channel, ssrc)
		if err != nil {
			return mediaPlan{}, fmt.Errorf("listen media: %w", err)
		}
		answer.Port, answer.Setup = port, SetupPassive
		return mediaPlan{answer: answer}, nil
	default:
		answer.Port, answer.Setup = discardPort, SetupActive
		return mediaPlan{answer: answer, start: func(ctx context.Context) error {
			return d.cfg.Media.Send(ctx, channel, ssrc, offer.IP, offer.Port, false, 0)
		}}, nil
	}
}

func (d *Device) nextMediaPort() int {
	return d.cfg.MediaPortBase + int(d.mediaPort.Add(1)%mediaPortSpan)
}

func (d *Device) handleAck(req *sip.Request, tx sip.ServerTransaction) {
	d.mu.Lock()
	call := d.calls[callID(req)]
	d.mu.Unlock()
	if call == nil {
		return
	}
	if err := call.dlg.ReadAck(req, tx); err != nil {
		d.log.Warn("read ack failed", slog.Any("error", err))
	}
}

func (d *Device) handleBye(req *sip.Request, tx sip.ServerTransaction) {
	id := callID(req)
	d.mu.Lock()
	call := d.calls[id]
	d.mu.Unlock()
	if call == nil {
		respond(d.log, tx, req, sip.StatusCallTransactionDoesNotExists, "Call/Transaction Does Not Exist")
		return
	}
	d.byes.Add(1)
	if err := call.dlg.ReadBye(req, tx); err != nil {
		d.log.Warn("read bye failed", slog.String("call_id", id), slog.Any("error", err))
	}
	ctx, cancel := context.WithTimeout(d.ctx, deviceOpTimeout)
	defer cancel()
	d.dropCall(ctx, id)
}

// dropCall 删除对话并停止对应的发流。
func (d *Device) dropCall(ctx context.Context, id string) {
	d.mu.Lock()
	call := d.calls[id]
	delete(d.calls, id)
	d.mu.Unlock()
	if call == nil {
		return
	}
	if err := d.cfg.Media.Stop(ctx, call.channel, call.ssrc); err != nil {
		d.mediaErrors.Add(1)
		d.log.Warn("stop media failed", slog.String("call_id", id), slog.Any("error", err))
	}
}
