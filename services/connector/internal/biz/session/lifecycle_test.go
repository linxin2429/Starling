package session

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/services/connector/conf"
	"github.com/linxin2429/Starling/services/connector/internal/biz"
	"github.com/linxin2429/Starling/services/connector/internal/biz/connevent"
	"github.com/linxin2429/Starling/services/connector/internal/biz/uplink"
)

func TestTakeoverDuringAndAfterClaim(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		f := setup(t)
		f.previous = "node-2"
		f.outcome = biz.Timeout
		l, first := f.online(t)
		cmd := <-f.commands
		require.Equal(t, biz.KickSession, cmd.Action)
		require.Equal(t, l.Session().Epoch, cmd.Epoch)
		require.True(t, l.Ready())
		require.Same(t, l, f.Current(f.device.Key))
		require.Same(t, l, f.Connection(l.Session().ConnectionID()))
		require.Nil(t, f.Connection("invalid"))
		require.Nil(t, f.Connection("invalid#1"))
		require.Nil(t, f.Connection(l.Session().ClientID()+"#0"))
		require.Equal(t, biz.ConnectEvent, (<-f.events).Kind)

		f.previous = "node-1"
		next, second := f.online(t)
		require.True(t, first.Closed())
		require.False(t, l.Ready())
		require.Equal(t, biz.SessionTakenOver, l.Closing())
		require.Equal(t, biz.SessionTakenOver, (<-f.events).Reason)
		require.Equal(t, next.Session().Epoch, (<-f.events).Session.Epoch)
		require.Same(t, next, f.Current(f.device.Key))
		require.Equal(t, l.Session().Epoch, (<-f.releases).Epoch)
		l.Closed(biz.ConnectionLost, true, 0)
		l.Connected()
		require.Empty(t, f.events)
		require.Empty(t, f.releases)
		second.Disconnect(biz.Disconnect)
		require.NoError(t, f.Events.Wait(ctx))
		require.Nil(t, f.Current(f.device.Key))
		require.Equal(t, next.Session().Epoch, (<-f.releases).Epoch)
		require.Equal(t, biz.Disconnect, (<-f.events).Reason)
		require.Zero(t, f.active.Load())

		f.onClaim = func(s biz.Session) {
			result, count := f.HandleControl(ctx, biz.Control{
				Action: biz.KickSession, ClientID: s.ClientID(), TenantID: s.TenantID, Epoch: 10, Reason: string(biz.SessionTakenOver),
			})
			require.Equal(t, biz.Done, result)
			require.Equal(t, 1, count)
		}
		hs, _ := f.connect(ctx)
		require.Equal(t, biz.TakenOver, hs.Result)
		require.False(t, hs.Link.Ready())
		hs.Link.Closed(biz.ConnectionLost, true, 0)
		require.NoError(t, f.Events.Wait(ctx))
		require.Equal(t, biz.SessionTakenOver, (<-f.events).Reason)
		require.Zero(t, f.active.Load())
	})
}

func TestRegisteredWithoutConnack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		ctx := t.Context()
		hs, _ := f.connect(ctx)
		require.Equal(t, biz.Accepted, hs.Result)
		require.Empty(t, f.events)
		hs.Link.Closed(biz.ConnectionLost, true, 0)
		require.NoError(t, f.Events.Wait(ctx))
		event := <-f.events
		require.Equal(t, biz.DisconnectEvent, event.Kind)
		require.Equal(t, biz.ConnectionLost, event.Reason)
		require.Equal(t, hs.Session.Epoch, event.Session.Epoch)
		require.Equal(t, hs.Session.Epoch, (<-f.releases).Epoch)
		require.Empty(t, f.events)
		require.Nil(t, f.Current(f.device.Key))
		f.Rejected(hs.Session, biz.AuthFailed, 0x86)
		synctest.Wait()
		require.Len(t, f.traces, 2)
		f.Reaped()
		require.False(t, f.ValidLease())
		hs, _ = f.connect(ctx)
		require.Equal(t, biz.Draining, hs.Result)
	})
}

func TestProbableRegistration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		ctx := t.Context()
		f.claimErr = errors.New("登记响应丢失")
		hs, _ := f.connect(ctx)
		require.Equal(t, biz.RegistryUnavailable, hs.Result)
		require.Nil(t, hs.Link)
		require.Len(t, f.table.unknown(), 1)
		require.Empty(t, f.releases)
		f.lookupErr = errors.New("读取失败")
		f.round(ctx)
		require.Len(t, f.table.unknown(), 1)
		f.lookupErr = nil
		f.row = biz.Lookup{Found: true, Session: hs.Session}
		f.row.Session.Epoch = 11
		f.round(ctx)
		require.Empty(t, f.table.unknown())
		require.NoError(t, f.Events.Wait(ctx))
		e := <-f.events
		require.Equal(t, int64(11), e.Session.Epoch)
		require.Equal(t, biz.ConnectionLost, e.Reason)
		require.Equal(t, e.Session.Epoch, (<-f.releases).Epoch)
		f.row.Found = false
		f.connect(ctx)
		require.NoError(t, f.Drain(ctx))
		require.Zero(t, (<-f.releases).Epoch)
		require.Empty(t, f.events)
	})
}

func TestConcurrentDrainPacing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		for i := range 23 {
			k := f.device.Key
			k.DeviceName = fmt.Sprintf("dev-%04d", i)
			f.identity(t, k)
			f.online(t)
		}
		require.Equal(t, int64(23), f.active.Load())
		drained := make(chan error, 1)
		go func() { drained <- f.Drain(t.Context()) }()
		synctest.Wait()
		require.True(t, f.Draining())
		require.Empty(t, drained)
		require.Equal(t, int64(13), f.active.Load())
		f.clk.Advance(time.Second)
		synctest.Wait()
		require.Equal(t, int64(3), f.active.Load())
		f.clk.Advance(time.Second)
		synctest.Wait()
		require.NoError(t, <-drained)
		require.Zero(t, f.active.Load())
		require.Len(t, f.releases, 23)
	})
}

func TestDrainRateDuringRenewal(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		cfg := conf.DefaultConfig()
		cfg.ConnEvents.TotalRate, cfg.ConnEvents.DrainRate = 4, 4
		parts := uplink.NewPartitions(4, cfg.ConnEvents, cfg.Uplink.StallAfter, f.clk, f.Metrics)
		f.Events = connevent.New(cfg.ConnEvents, 4, cfg.Uplink.CommitTimeout, parts, f.bus, f.clk, f.Tasks, f.Log)
		for i := range 3 {
			k := f.device.Key
			k.DeviceName = fmt.Sprintf("dev-%04d", i)
			f.identity(t, k)
			f.online(t)
		}
		// 模拟四个存活节点，正常额度每秒一次，摘流时每秒四次。切换本身不能补充令牌。
		f.Events.SetNodes(4)
		drained := make(chan error, 1)
		go func() { drained <- f.Drain(t.Context()) }()
		synctest.Wait()
		require.Len(t, f.releases, 1)
		require.Empty(t, drained)
		f.Events.SetNodes(4)
		f.clk.Advance(500 * time.Millisecond)
		synctest.Wait()
		require.Len(t, f.releases, 3)
		require.NoError(t, <-drained)
	})
}

func TestDrainPreservesPendingAcknowledgements(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		l, w := f.online(t)
		f.blockedAck = make(chan error, 1)
		ack := make(chan biz.Ack, 1)
		out := l.Publish(&biz.Message{Topic: "test", QoS: 1}, func(a biz.Ack) { ack <- a })
		require.Equal(t, biz.Queued, out.Result)
		drained := make(chan error, 1)
		go func() { drained <- f.Drain(t.Context()) }()
		synctest.Wait()
		require.Empty(t, ack)
		require.Empty(t, drained)
		require.False(t, l.Ready())
		require.True(t, l.CanAcknowledge())
		require.False(t, w.Closed())
		require.Equal(t, biz.DeliveryError, l.Deliver(&biz.Outbound{}, false).Result)
		require.Equal(t, biz.TakenOver, l.Publish(&biz.Message{QoS: 1}, nil).Result)
		f.blockedAck <- nil
		synctest.Wait()
		require.Equal(t, biz.Committed, (<-ack).Result)
		require.NoError(t, <-drained)
		require.True(t, w.Closed())
		require.Equal(t, biz.NodeDrain, l.Closing())
		require.False(t, l.CanAcknowledge())
	})
}

func TestRegistryFailurePaths(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		f := setup(t)
		f.disabled = true
		hs, _ := f.connect(ctx)
		require.Equal(t, biz.NotAuthorized, hs.Result)
		require.Empty(t, f.table.targets(biz.Control{Action: biz.KickTenant, TenantID: f.device.TenantID}))
		f.disabled = false
		f.indexErr = errors.New("索引写入失败")
		hs, _ = f.connect(ctx)
		require.Equal(t, biz.RegistryUnavailable, hs.Result)
		require.Zero(t, f.epoch)
		f.indexErr = nil
		// 索引可能已写入，下一轮对账核对条目后移除。
		require.Len(t, f.table.unknown(), 1)
		f.round(ctx)
		require.Empty(t, f.table.unknown())
		require.Zero(t, (<-f.releases).Epoch)
		f.claim = biz.Stale
		hs, _ = f.connect(ctx)
		require.Equal(t, biz.RegistryUnavailable, hs.Result)
		require.Len(t, f.releases, 3)
		require.Empty(t, f.events)
		f.claim = biz.Registered
		f.clk.Advance(16 * time.Second)
		hs, _ = f.connect(ctx)
		require.Equal(t, biz.RegistryUnavailable, hs.Result)
		f.Renewed(f.clk.Now())
		f.onClaim = func(biz.Session) { f.draining.Store(true) }
		hs, _ = f.connect(ctx)
		require.Equal(t, biz.Draining, hs.Result)
		stopped, cancel := context.WithCancel(ctx)
		cancel()
		require.ErrorIs(t, f.Drain(stopped), context.Canceled)
		hs.Link.Closed(biz.ConnectionLost, true, 0)
		require.NoError(t, f.Events.Wait(ctx))
		require.Zero(t, f.active.Load())
	})
}

func TestCredentialRevokedBeforeClaimResult(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		ctx := t.Context()
		f.onClaim = func(s biz.Session) {
			for _, msg := range []biz.Control{
				{Action: biz.KickSession, ClientID: s.ClientID(), Epoch: 100, Reason: string(biz.SessionTakenOver)},
				{Action: biz.KickDevice, DeviceID: s.DeviceID, Revision: s.Revision + 1, Reason: string(biz.Disabled)},
			} {
				msg.TenantID = s.TenantID
				outcome, count := f.HandleControl(ctx, msg)
				require.Equal(t, biz.Done, outcome)
				require.Equal(t, 1, count)
			}
		}
		hs, _ := f.connect(ctx)
		require.Equal(t, biz.TakenOver, hs.Result)
		require.False(t, hs.Link.Ready())
		hs.Link.Closed(biz.ConnectionLost, true, 0)
		require.NoError(t, f.Events.Wait(ctx))
		require.Equal(t, biz.Disabled, (<-f.events).Reason)
		require.Zero(t, f.active.Load())
	})
}

func TestReapedDoesNotRemoveRegistry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		online, _ := f.online(t)
		<-f.events
		f.Reaped()
		require.NoError(t, f.Drain(t.Context()))
		require.Empty(t, f.releases)
		e := <-f.events
		require.Equal(t, online.Session().Epoch, e.Session.Epoch)
		require.Equal(t, biz.NodeDrain, e.Reason)

		during := setup(t)
		during.onClaim = func(biz.Session) { during.Reaped() }
		during.claim = biz.Stale
		hs, _ := during.connect(t.Context())
		require.Equal(t, biz.Draining, hs.Result)
		require.Nil(t, hs.Link)
		require.Empty(t, during.releases)
	})
}

func TestExpiredLeaseBetweenIndexAndClaim(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		f.onIndex = func() { f.clk.Advance(f.opts.LeaseTTL + time.Nanosecond) }
		hs, _ := f.connect(t.Context())
		require.Equal(t, biz.RegistryUnavailable, hs.Result)
		require.Nil(t, hs.Link)
		require.Zero(t, f.epoch)
		require.Len(t, f.releases, 1)
		require.Zero(t, (<-f.releases).Epoch)

		f.Renewed(f.clk.Now())
		f.onIndex = f.Reaped
		hs, _ = f.connect(t.Context())
		require.Equal(t, biz.Draining, hs.Result)
		require.Zero(t, f.epoch)
		require.Empty(t, f.releases)
		require.Empty(t, f.events)
		require.Zero(t, f.active.Load())
	})
}

// TestDrainWaitsForQoS2Write 将 JetStream 确认和传输写完分为两个可控步骤。
// 第二个步骤之前即使同步 Publish 已经返回，摘流也不能先关闭连接。
func TestDrainWaitsForQoS2Write(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		l, w := f.online(t)
		require.Equal(t, biz.ConnectEvent, (<-f.events).Kind)
		f.blockedAck = make(chan error, 1)
		committed := make(chan biz.Ack, 1)
		go func() { committed <- l.Publish(&biz.Message{QoS: 2, Topic: "up"}, nil) }()
		require.Equal(t, biz.PublishEvent, (<-f.events).Kind)

		drained := make(chan error, 1)
		go func() { drained <- f.Drain(t.Context()) }()
		synctest.Wait()
		require.False(t, l.Ready())
		require.Empty(t, committed)
		require.Empty(t, drained)

		f.blockedAck <- nil
		ack := <-committed
		synctest.Wait()
		require.Equal(t, biz.Committed, ack.Result)
		require.False(t, w.Closed())
		require.True(t, l.CanAcknowledge())
		require.Empty(t, drained)
		require.Empty(t, f.events)
		require.NotNil(t, ack.Finish)
		ack.Finish()
		synctest.Wait()
		require.NoError(t, <-drained)
		require.True(t, w.Closed())
		require.Equal(t, biz.NodeDrain, (<-f.events).Reason)
		require.Nil(t, l.Publish(&biz.Message{QoS: 2}, nil).Finish)
	})
}

func TestQoS2ClosePolicy(t *testing.T) {
	for _, reason := range []biz.Reason{
		biz.NodeDrain, biz.Disabled, biz.SessionTakenOver, biz.AccessReset, biz.CertificateRevoked,
	} {
		t.Run(string(reason), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := setup(t)
				l, w := f.online(t)
				ack := l.Publish(&biz.Message{QoS: 2, Topic: "up", Problem: biz.ACLDenied}, nil)
				require.Equal(t, biz.Denied, ack.Result)
				require.NotNil(t, ack.Finish)
				start := time.Now()
				l.close(t.Context(), reason)
				synctest.Wait()
				if reason == biz.NodeDrain {
					require.False(t, w.Closed())
					require.True(t, l.CanAcknowledge())
					// 不让传输层完成。只有摘流预算到期后才能强制结束。
					require.NoError(t, f.Drain(t.Context()))
					require.Equal(t, f.opts.CommitTimeout, time.Since(start))
				} else {
					require.Zero(t, time.Since(start))
				}
				require.True(t, w.Closed())
				require.False(t, l.CanAcknowledge())
				require.Equal(t, reason, l.Closing())
				ack.Finish()
				require.NoError(t, l.stream.Drain(t.Context()))
			})
		})
	}
}

func TestDrainWaitsForQoS1AndQoS2(t *testing.T) {
	for _, first := range []string{"PUBACK", "PUBREC"} {
		t.Run(first, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := setup(t)
				l, w := f.online(t)
				f.blockedAck = make(chan error, 1)
				ack1 := make(chan biz.Ack, 1)
				queued := l.Publish(&biz.Message{QoS: 1, Topic: "up"}, func(a biz.Ack) { ack1 <- a })
				require.Equal(t, biz.Queued, queued.Result)
				// 前一条等待 JetStream 的确认时，读循环已有一个待回写的否定 PUBREC。
				denied := l.Publish(&biz.Message{QoS: 2, Topic: "up", Problem: biz.ACLDenied}, nil)
				require.Equal(t, biz.Denied, denied.Result)
				require.NotNil(t, denied.Finish)
				finishFirst, finishLast := func() { f.blockedAck <- nil }, denied.Finish
				if first == "PUBREC" {
					finishFirst, finishLast = finishLast, finishFirst
				}
				drained := make(chan error, 1)
				go func() { drained <- f.Drain(t.Context()) }()
				synctest.Wait()
				finishFirst()
				synctest.Wait()
				require.Empty(t, drained)
				require.False(t, w.Closed())
				require.True(t, l.CanAcknowledge())
				finishLast()
				synctest.Wait()
				require.Len(t, ack1, 1)
				require.Equal(t, biz.Committed, (<-ack1).Result)
				require.NoError(t, <-drained)
				require.True(t, w.Closed())
			})
		})
	}
}

func TestQoS2DrainInterrupted(t *testing.T) {
	for _, reason := range []biz.Reason{
		biz.SessionTakenOver, biz.Disabled, biz.CertificateRevoked, biz.Suspended, biz.ConnectionLost,
	} {
		t.Run(string(reason), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := setup(t)
				f.spec.Identity.Fingerprint = "first"
				l, w := f.online(t)
				require.Equal(t, biz.ConnectEvent, (<-f.events).Kind)
				ack := l.Publish(&biz.Message{QoS: 2, Topic: "up"}, nil)
				require.Equal(t, biz.Committed, ack.Result)
				require.Equal(t, biz.PublishEvent, (<-f.events).Kind)
				require.NotNil(t, ack.Finish)
				ctx := t.Context()
				start := time.Now()
				l.close(ctx, biz.NodeDrain)
				synctest.Wait()
				require.False(t, l.mark(biz.NodeDrain))
				require.True(t, l.CanAcknowledge())
				s := l.Session()
				c := biz.Control{TenantID: s.TenantID, DeviceID: s.DeviceID, Reason: string(reason)}
				switch reason {
				case biz.SessionTakenOver:
					c.Action, c.ClientID, c.Epoch = biz.KickSession, s.ClientID(), s.Epoch+1
				case biz.Disabled:
					c.Action, c.Revision = biz.KickDevice, s.Revision+1
				case biz.CertificateRevoked:
					c.Action, c.Fingerprint = biz.KickCertificate, s.Fingerprint
				case biz.Suspended:
					c.Action = biz.KickTenant
				case biz.ConnectionLost:
					w.Disconnect(reason)
				default:
					t.Fatalf("测试未定义 %s 对应的控制动作", reason)
				}
				if reason != biz.ConnectionLost {
					result, hits := f.HandleControl(ctx, c)
					require.Equal(t, biz.Done, result)
					require.Equal(t, 1, hits)
				}
				synctest.Wait()
				require.False(t, l.CanAcknowledge())
				require.True(t, w.Closed())
				require.Len(t, f.events, 1)
				expected := reason
				if reason == biz.ConnectionLost {
					expected = biz.NodeDrain
				}
				require.Equal(t, expected, (<-f.events).Reason)
				require.NoError(t, f.Drain(ctx))
				// 即使套接字尚未回报写失败，摘流任务也须能退出。
				f.Tasks.Stop()
				require.Zero(t, time.Since(start))
				ack.Finish()
			})
		})
	}
}

func TestDrainCloseScheduling(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := setup(t)
		ctx := t.Context()
		// 已登记而尚未写出 CONNACK，此时没有可等待的上行。
		hs, w := f.connect(ctx)
		require.Equal(t, biz.Accepted, hs.Result)
		l := hs.Link.(*link)
		l.close(ctx, biz.NodeDrain)
		require.False(t, w.Closed())
		l.Connected()
		synctest.Wait()
		require.True(t, w.Closed())
		require.Equal(t, biz.NodeDrain, l.Closing())

		// 任务排队和实际等待之间到达的接管也能抢先关闭。
		next, wire := f.online(t)
		require.True(t, next.mark(biz.NodeDrain))
		next.close(ctx, biz.SessionTakenOver)
		next.sendClose(ctx, biz.NodeDrain)
		synctest.Wait()
		require.True(t, wire.Closed())
		require.Equal(t, biz.SessionTakenOver, next.Closing())

		// 确认已经排空、即将写 DISCONNECT 时，第一条关闭原因不再允许被更改。
		last, socket := f.online(t)
		require.True(t, last.mark(biz.NodeDrain))
		require.True(t, last.waitForAcks(ctx))
		require.False(t, last.CanAcknowledge())
		s := last.Session()
		result, hits := f.HandleControl(ctx, biz.Control{
			Action: biz.KickSession, ClientID: s.ClientID(), Epoch: s.Epoch + 1,
			TenantID: s.TenantID, Reason: string(biz.SessionTakenOver),
		})
		require.Equal(t, biz.NotFound, result)
		require.Zero(t, hits)
		require.Equal(t, biz.NodeDrain, last.Closing())
		socket.Disconnect(biz.NodeDrain)
	})
}
