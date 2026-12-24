package session

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/linxin2429/Starling/sdk/device-go/internal/events"
	"github.com/linxin2429/Starling/sdk/device-go/internal/transport"
)

func TestClassify(t *testing.T) {
	for _, tc := range []struct {
		class               string
		delay               time.Duration
		connack, disconnect []byte
		failures            []error
		alert               bool
	}{
		{"immediate", 500 * time.Millisecond, nil, []byte{0x8d}, []error{transport.ErrPing}, false},
		{"normal", 500 * time.Millisecond, []byte{0x80, 0xfe}, []byte{0x98, 0xfe}, []error{transport.ErrLost, transport.ErrAck}, false},
		{"drain", 2500 * time.Millisecond, nil, []byte{0x8b}, nil, false},
		{"busy", 30500 * time.Millisecond, []byte{0x88, 0x89, 0x9f, 3}, []byte{0x89}, nil, false},
		{"throttled", 60500 * time.Millisecond, nil, []byte{0x96}, nil, true},
		{"long", 330 * time.Second, []byte{0x84, 0x85, 0x86, 0x87, 0x8a, 0x8c, 0x97, 0x9a, 1, 2, 4, 5}, []byte{0x82, 0x87, 0x95}, []error{ErrSubscription, transport.ErrTLS}, true},
		{"stop", 0, nil, []byte{0x8e}, nil, false},
	} {
		t.Run(tc.class, func(t *testing.T) {
			check := func(d events.Disconnect) {
				t.Helper()
				p := Policy{random: func() float64 { return .5 }}
				alert := p.Decide(&d, time.Time{})
				if alert != tc.alert || d.Class != tc.class || d.RetryIn != tc.delay {
					t.Fatalf("告警 %v 分类 %+v", alert, d)
				}
			}
			for _, code := range tc.connack {
				check(events.Disconnect{Err: &transport.Refused{Code: code}})
			}
			for _, code := range tc.disconnect {
				check(events.Disconnect{By: "server", Code: code})
			}
			for _, err := range tc.failures {
				check(events.Disconnect{Err: err})
			}
		})
	}
}

func TestBackoffAndAbandon(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := Policy{random: func() float64 { return .5 }}
		for i := range 12 {
			d := events.Disconnect{}
			p.Decide(&d, time.Time{})
			if want := min(time.Second<<i, 120*time.Second) / 2; d.RetryIn != want {
				t.Fatalf("第 %d 次等待 %v, 希望 %v", i, d.RetryIn, want)
			}
		}
		d := events.Disconnect{}
		p.Decide(&d, time.Now().Add(-time.Minute))
		if d.RetryIn != 500*time.Millisecond {
			t.Fatalf("未归零 %v", d)
		}
		p.Abandon()
		<-time.After(30 * time.Second)
		d = events.Disconnect{By: "server", Code: 0x8e}
		p.Decide(&d, time.Time{})
		if d.Class != "normal" {
			t.Fatal(d)
		}
		p.Decide(&d, time.Time{})
		if d.Class != "stop" {
			t.Fatal(d)
		}
		p.Abandon()
		<-time.After(31 * time.Second)
		p.Decide(&d, time.Time{})
		if d.Class != "stop" {
			t.Fatal(d)
		}
	})
}
