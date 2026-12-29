// SPDX-License-Identifier: MIT

package mqtt

import (
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"
)

type publishGuard struct {
	net.Conn
	size int
	fail error
	done int
	wait chan struct{}
}

func (g *publishGuard) BeforePublish(ctx context.Context, n int, _ time.Time) error {
	g.size = n
	if g.wait != nil {
		close(g.wait)
		<-ctx.Done()
		return ctx.Err()
	}
	return g.fail
}

func (g *publishGuard) AfterPublish() { g.done++ }

func TestStopCancelsPublishWait(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()
	guard := &publishGuard{Conn: a, wait: make(chan struct{})}
	cl := idleBroker(0).NewClient(guard, "test", "test", false)
	defer cl.Stop(nil)
	read := make(chan error, 1)
	go func() {
		read <- cl.Read(func(*Client, packets.Packet) error { return errors.New("不应处理正文") })
	}()
	if _, err := b.Write([]byte{0x34, 100}); err != nil {
		t.Fatal(err)
	}
	<-guard.wait
	cl.Stop(nil)
	if err := <-read; !errors.Is(err, context.Canceled) || guard.done != 0 {
		t.Fatalf("等待时停止连接，err=%v releases=%d", err, guard.done)
	}
}

func TestGuardBeforeBody(t *testing.T) {
	for _, refused := range []bool{false, true} {
		a, b := net.Pipe()
		guard := &publishGuard{Conn: a}
		if refused {
			guard.fail = errors.New("已取消")
		}
		cl := idleBroker(0).NewClient(guard, "test", "test", false)
		written := make(chan error, 1)
		go func() {
			defer b.Close()
			_, err := b.Write([]byte{0x32, 100})
			written <- err
		}()
		err := cl.Read(func(*Client, packets.Packet) error { t.Fatal("不完整报文进入处理"); return nil })
		cl.Stop(nil)
		if writeErr := <-written; writeErr != nil {
			t.Fatal(writeErr)
		}
		if err == nil || guard.size != 100 || (refused && (err != guard.fail || guard.done != 0)) || (!refused && guard.done != 1) {
			t.Fatalf("refused=%v size=%d releases=%d err=%v", refused, guard.size, guard.done, err)
		}
	}
}

func idleBroker(n int) *Server {
	s := New(&Options{DisableSysTopics: true})
	for i := 0; i < n; i++ {
		cl := &Client{ID: fmt.Sprintf("a1B2c3D4e5F.dev-%08d#1750000000000", i)}
		cl.State.Inflight = NewInflights()
		cl.State.Inbound = NewInflights()
		s.Clients.Add(cl)
	}
	return s
}

func TestIdleExpiryAllocations(t *testing.T) {
	s := idleBroker(1000)
	allocs := testing.AllocsPerRun(5, func() {
		s.clearExpiredClients(100)
		s.clearExpiredInflights(100)
	})
	if allocs > 10 || s.Clients.Len() != 1000 {
		t.Fatalf("清理空闲连接分配 %.0f 次，剩余 %d 个连接", allocs, s.Clients.Len())
	}
}

func BenchmarkIdleExpiry(b *testing.B) {
	for _, n := range []int{10000, 25000, 50000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			s := idleBroker(n)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				s.clearExpiredClients(100)
				s.clearExpiredInflights(100)
			}
			b.StopTimer()
			if s.Clients.Len() != n {
				b.Fatal("清理期间误删连接")
			}
		})
	}
}
