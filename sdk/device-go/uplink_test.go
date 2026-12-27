package device

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/linxin2429/Starling/protocol/alink"
	"github.com/linxin2429/Starling/sdk/device-go/internal/peertest"
)

type outcome struct {
	receipt *Receipt
	err     error
}

type completion chan outcome

func (c completion) option() ReportOption {
	return WithCompletion(func(r *Receipt, err error) { c <- outcome{r, err} })
}

func (c completion) wait(t *testing.T) outcome {
	t.Helper()
	select {
	case v := <-c:
		return v
	case <-time.After(2 * time.Minute):
		t.Fatal("未完成上报")
	}
	return outcome{}
}

func (c completion) checkEmpty(t *testing.T) {
	t.Helper()
	synctest.Wait()
	select {
	case v := <-c:
		t.Fatalf("额外的完成回调 %+v", v)
	default:
	}
}

func sendReply(t *testing.T, p *peertest.Peer, m peertest.Publication, id string, code alink.Code) {
	t.Helper()
	b, err := alink.EncodeReply(alink.Reply{ID: id, Code: code, Msg: "result", Data: []byte(`{"dropped":["bad"]}`)})
	must(t, err)
	p.Down(m.Topic+"_reply", b, 0)
}

func TestApplicationReply(t *testing.T) {
	for _, code := range []alink.Code{200, 400, 501, 6102, 429, 500, 599} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := setup(t, config(MQTT5))
				done := make(completion, 4)
				params := Properties{"v": 1}
				receipt, err := f.ReportProperties(t.Context(), params, done.option())
				must(t, err)
				params["v"] = 2
				f.start()
				p := f.online()
				attempts := 1
				if code == 429 || (code >= 500 && code != 501 && code <= 599) {
					attempts = 4
				}
				var prev peertest.Publication
				for i := range attempts {
					m := p.Published(1)
					if i > 0 && (prev.PacketID == m.PacketID || !bytes.Equal(prev.Payload, m.Payload)) {
						t.Fatal("重发内容变化或未重新分配报文标识符")
					}
					prev = m
					req, err := alink.ParseRequest(m.Payload)
					must(t, err)
					if req.ID != receipt.ID || req.NoReply || string(req.Params) != `{"v":1}` || req.Timestamp.IsZero() {
						t.Fatalf("上报错误 %s", m.Payload)
					}
					if i == 0 {
						sendReply(t, p, m, req.ID, code)
						done.checkEmpty(t)
						p.Ack(m, 0x10)
					} else {
						p.Ack(m, 0)
						sendReply(t, p, m, req.ID, code)
					}
				}
				v := done.wait(t)
				r := v.receipt
				if !r.Committed || r.Attempts != attempts || r.ID != receipt.ID || r.Reply == nil || r.Reply.Code != code || string(r.Reply.Data) != `{"dropped":["bad"]}` {
					t.Fatalf("回执错误 %+v", r)
				}
				if code == 200 {
					must(t, v.err)
				} else if re, ok := errors.AsType[*ReplyError](v.err); !ok || re.Code != int(code) || re.Msg != "result" || strings.Contains(re.Error(), "result") {
					t.Fatal(v.err)
				}
				f.stop(p)
				done.checkEmpty(t)
			})
		})
	}
}

func TestEmptyIDAndTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fault := make(chan UplinkFault, 1)
		ignored := make(chan Ignored, 2)
		f := setup(t, config(MQTT5), WithHooks(Hooks{
			UplinkFault: func(v UplinkFault) { fault <- v }, DownlinkIgnored: func(v Ignored) { ignored <- v },
		}))
		f.start()
		p := f.online()
		done := make(completion, 2)
		start := time.Now()
		r, err := f.ReportEvent(t.Context(), "motion", nil, done.option())
		must(t, err)
		for i := range 4 {
			m := p.Published(1)
			p.Ack(m, 0)
			if i == 0 {
				sendReply(t, p, m, "", 400)
				if v := <-fault; v.LastID != r.ID || v.Code != 400 || v.LastSent != start || v.Msg != "result" {
					t.Fatalf("空 ID 缺少线索 %+v", v)
				}
				sendReply(t, p, m, "other", 200)
				if v := <-ignored; v.Reason != "unmatched_reply" {
					t.Fatal(v)
				}
				p.Down(m.Topic+"_reply", []byte("?"), 0)
				if v := <-ignored; v.Reason != "malformed" {
					t.Fatal(v)
				}
			}
		}
		v := done.wait(t)
		if !errors.Is(v.err, ErrReplyTimeout) || !v.receipt.Committed || v.receipt.Attempts != 4 {
			t.Fatal(v)
		}
		if elapsed := time.Since(start); elapsed < 54*time.Second || elapsed > 61*time.Second {
			t.Fatal(elapsed)
		}
		f.stop(p)
		done.checkEmpty(t)
	})
}

func TestNegativeAcknowledgements(t *testing.T) {
	for _, code := range []byte{0x83, 0x97, 0x80, 0x91, 0x87, 0x90, 0x99} {
		t.Run(fmt.Sprintf("%02x", code), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				pauses := make(chan time.Duration, 3)
				f := setup(t, config(MQTT5), WithHooks(Hooks{UplinkPaused: func(b byte, d time.Duration) {
					if b != code {
						t.Errorf("暂停原因 %x", b)
					}
					pauses <- d
				}}))
				done := make(completion, 4)
				f.start()
				p := f.online()
				var a [2]peertest.Publication
				for i := range a {
					_, err := f.ReportProperties(t.Context(), Properties{"v": i}, WithoutReply(), done.option())
					must(t, err)
					a[i] = p.Published(1)
				}
				then := time.Now()
				for _, m := range a {
					p.Ack(m, code)
				}
				reject := code == 0x87 || code == 0x90 || code == 0x99
				if !reject {
					d := <-pauses
					low := time.Duration(0)
					if code == 0x97 {
						low = 30 * time.Second
					}
					if d < low || d >= low+time.Second {
						t.Fatal(d)
					}
					for _, m := range a {
						retry := p.Published(1)
						if !bytes.Equal(retry.Payload, m.Payload) || m.PacketID == retry.PacketID || time.Since(then) != d {
							t.Fatal("重发不匹配")
						}
						p.Ack(retry, 0)
					}
				}
				for range a {
					v := done.wait(t)
					if reject {
						if e, ok := errors.AsType[*RejectedError](v.err); !ok || e.Code != code || e.Error() == "" || v.receipt.Committed {
							t.Fatal(v.err)
						}
					} else {
						must(t, v.err)
					}
				}
				f.stop(p)
				if len(pauses) != 0 || f.Pending() != 0 {
					t.Fatal("重复暂停或未清理")
				}
				done.checkEmpty(t)
			})
		})
	}
}

func TestDisconnectAndRetry(t *testing.T) {
	both(t, func(t *testing.T, proto string) {
		lost := make(chan Disconnect, 4)
		f := setup(t, config(proto), WithHooks(Hooks{Disconnected: func(d Disconnect) { lost <- d }}))
		done := make(completion, 3)
		f.start()
		p := f.online()
		r, err := f.ReportEvent(t.Context(), "motion", Properties{}, done.option())
		must(t, err)
		then := time.Now()
		m := p.Published(1)
		if d := <-lost; d.Class != "normal" || time.Since(then) != 15*time.Second {
			t.Fatalf("未等待 PUBACK %+v, %v", d, time.Since(then))
		}
		p = f.online()
		n := p.Published(1)
		if !bytes.Equal(n.Payload, m.Payload) {
			t.Fatal("重连后重发不一致")
		}
		p.Ack(n, 0)
		synctest.Wait()
		<-time.After(9 * time.Second)
		p.Close()
		<-lost
		p = f.online()
		then = time.Now()
		n = p.Published(1)
		if !bytes.Equal(n.Payload, m.Payload) || time.Since(then) < 12*time.Second {
			t.Fatal("未重新计时")
		}
		p.Ack(n, 0)
		sendReply(t, p, n, r.ID, 200)
		v := done.wait(t)
		must(t, v.err)
		if v.receipt.Attempts != 3 || !v.receipt.Committed {
			t.Fatal(v.receipt)
		}
		f.stop(p)
		done.checkEmpty(t)
	})
}

func TestCancellation(t *testing.T) {
	for _, stage := range []string{"queued", "sent", "committed"} {
		t.Run(stage, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := setup(t, config(MQTT5))
				done := make(completion, 3)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				_, err := f.ReportProperties(ctx, Properties{"v": 1}, done.option())
				must(t, err)
				if stage == "queued" {
					cancel()
					synctest.Wait()
				}
				f.start()
				p := f.online()
				if stage != "queued" {
					m := p.Published(1)
					if stage == "committed" {
						p.Ack(m, 0)
						synctest.Wait()
					}
					cancel()
					if stage == "sent" {
						synctest.Wait()
						p.Ack(m, 0)
					}
				}
				v := done.wait(t)
				if !errors.Is(v.err, context.Canceled) || errors.Is(v.err, ErrOutcomeUnknown) != (stage == "sent") ||
					v.receipt.Committed != (stage == "committed") || f.Pending() != 0 {
					t.Fatalf("错误取消结果 %v %+v", v.err, v.receipt)
				}
				if _, err = f.PublishUser(ctx, "a", nil); !errors.Is(err, context.Canceled) {
					t.Fatal(err)
				}
				f.stop(p)
				done.checkEmpty(t)
			})
		})
	}
}

func TestPendingAcrossRun(t *testing.T) {
	both(t, func(t *testing.T, proto string) {
		f := setup(t, config(proto), WithDrainTimeout(0))
		done := make(completion, 2)
		f.start()
		p := f.online()
		src := []byte{1, 2, 3}
		receipt, err := f.PublishRaw(t.Context(), src, WithPublicationID("row"), done.option())
		must(t, err)
		src[0] = 4
		a := p.Published(1)
		// 零收尾时限下需保证写协程已经返回，此时只剩确认未完成。
		synctest.Wait()
		f.stop(p)
		if f.Pending() != 1 || receipt.ID != "row" {
			t.Fatal("遗漏待发报文")
		}
		done.checkEmpty(t)
		f.start()
		p = f.online()
		b := p.Published(1)
		if !bytes.Equal(b.Payload, a.Payload) || b.Payload[0] != 1 {
			t.Fatal("重发字节不一致")
		}
		p.Ack(b, 0)
		v := done.wait(t)
		must(t, v.err)
		if !v.receipt.Committed || v.receipt.Attempts != 2 || v.receipt.ID != "row" {
			t.Fatal(v.receipt)
		}
		f.stop(p)
		done.checkEmpty(t)
	})
}

func TestRetryCauses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		attempts := make(chan UplinkAttempt, 8)
		sending := make(chan time.Time, 8)
		f := setup(t, config(MQTT5), WithHooks(Hooks{
			UplinkSending: func(_ string, at time.Time) { sending <- at },
			UplinkAttempt: func(a UplinkAttempt) { attempts <- a },
		}))
		done := make(completion, 1)
		r, err := f.ReportProperties(t.Context(), Properties{"v": 1}, done.option())
		must(t, err)
		f.start()
		p := f.online()
		p.Ack(p.Published(1), 0x83)
		p.Published(1)
		p.Close()
		p = f.online()
		m := p.Published(1)
		p.Ack(m, 0)
		sendReply(t, p, m, r.ID, 503)
		p.Ack(p.Published(1), 0)
		m = p.Published(1)
		p.Ack(m, 0)
		sendReply(t, p, m, r.ID, 200)
		must(t, done.wait(t).err)
		for i, want := range []string{"", "nack", "disconnect", "reply_error", "reply_timeout"} {
			got := <-attempts
			if got.Attempt != i+1 || got.RetryCause != want || got.SentAt.IsZero() || got.SentAt != <-sending {
				t.Fatalf("第 %d 次 %+v", i, got)
			}
		}
		f.stop(p)
	})
}

func TestSendingBeforeAck(t *testing.T) {
	both(t, func(t *testing.T, protocol string) {
		sending := make(chan string, 3)
		attempts := make(chan UplinkAttempt, 3)
		early := make(chan string, 1)
		f := setup(t, config(protocol), WithHooks(Hooks{
			UplinkSending: func(id string, _ time.Time) { sending <- id },
			UplinkAttempt: func(a UplinkAttempt) { attempts <- a },
		}))
		must(t, f.HandleService("echo", func(context.Context, ServiceCall) (any, error) { return nil, nil }))
		must(t, f.HandleRawReply(func(context.Context, []byte) {
			select {
			case id := <-sending:
				early <- id
			default:
				early <- ""
			}
		}))
		done := make(completion, 1)
		_, err := f.PublishRaw(t.Context(), []byte("raw"), WithPublicationID("local"), done.option())
		must(t, err)
		if len(sending) != 0 {
			t.Fatal("入队时提前触发写出通知")
		}
		f.start()
		p := f.online()
		m := p.Published(1)
		p.Down(system+"thing/model/up_raw_reply", []byte{0xff, 0, 0}, 0)
		if <-early != "local" || len(attempts) != 0 {
			t.Fatal("写出通知与确认通知时序错误")
		}
		p.Ack(m, 0)
		must(t, done.wait(t).err)
		command(t, p, echoTopic, "req", "{}")
		answer(t, p, echoTopic, "req", 200)
		f.stop(p)
		if len(sending) != 0 || len(attempts) != 2 {
			t.Fatal("应答只应触发确认通知")
		}
	})
}
