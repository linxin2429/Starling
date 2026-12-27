package deviceclient

import "testing"

func FuzzChangedHandler(f *testing.F) {
	m := message(f, payload(2))
	f.Add(m.Data)
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		e := newEnv(t)
		e.read(t, testDN)
		msg := *m
		msg.Data = data
		if err := NewChangedHandler(e.cache).Handle(t.Context(), &msg); err != nil && !e.cache.Cached(testPK, testDN) {
			t.Fatal("无效消息使缓存失效")
		}
	})
}
