package dedup

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func start(t *testing.T, c *Cache, k Key, status Status) []byte {
	t.Helper()
	e, err := c.Begin(t.Context(), k, true)
	must(t, err)
	if e.Status != status {
		t.Fatalf("Begin(%v) 得到 %+v, 希望状态 %v", k, e, status)
	}
	return e.Reply
}

func finish(t *testing.T, c *Cache, k Key, reply []byte, evicted ...Key) {
	t.Helper()
	got, err := c.Complete(t.Context(), k, reply, true)
	must(t, err)
	if !slices.Equal(got, evicted) {
		t.Fatalf("淘汰 %v, 希望 %v", got, evicted)
	}
}

func TestMemoryStates(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := NewMemory(WithLimits(2, 5))
		a, b, d := Key{"service.reset", "1"}, Key{"service.reset", "2"}, Key{"down.raw", "1"}
		start(t, c, a, New)
		start(t, c, b, New)
		start(t, c, b, Executing)
		payload := []byte("1234")
		finish(t, c, b, payload)
		payload[0] = '-'
		got := start(t, c, b, Completed)
		if string(got) != "1234" {
			t.Fatal("保存的应答被修改")
		}
		got[1] = '-'
		if string(start(t, c, b, Completed)) != "1234" {
			t.Fatal("返回的应答不是副本")
		}
		start(t, c, d, New)
		finish(t, c, d, []byte("34"), b)
		start(t, c, a, Executing)
		start(t, c, b, New)
		finish(t, c, a, []byte("123456"), a)
		<-time.After(lifetime)
		start(t, c, d, New)
		start(t, c, b, Executing)
		finish(t, c, b, nil)
		start(t, c, b, New)
		must(t, c.Close())
		must(t, c.Close())
		if _, err := c.Begin(t.Context(), a, true); !errors.Is(err, errClosed) {
			t.Fatal(err)
		}
		if _, err := c.Complete(t.Context(), a, nil, true); !errors.Is(err, errClosed) {
			t.Fatal(err)
		}
	})
}

func TestConcurrentBegin(t *testing.T) {
	c := NewMemory()
	var count atomic.Int32
	var wg sync.WaitGroup
	for range 200 {
		wg.Go(func() {
			e, err := c.Begin(t.Context(), Key{"a", "b"}, false)
			if err != nil {
				t.Error(err)
			}
			if e.Status == New {
				count.Add(1)
			}
		})
	}
	wg.Wait()
	if count.Load() != 1 {
		t.Fatalf("执行了 %d 次", count.Load())
	}
	if _, err := c.Complete(t.Context(), Key{"a", "c"}, nil, true); err == nil {
		t.Fatal("没有执行的请求不能完成")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := c.Begin(ctx, Key{"a", "c"}, true); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func open(t *testing.T, name string) *Cache {
	t.Helper()
	c, err := OpenFile(name)
	must(t, err)
	return c
}

func TestJournalRestart(t *testing.T) {
	name := filepath.Join(t.TempDir(), "journal")
	c := open(t, name)
	a, b, d, e := Key{"service.test", "1"}, Key{"service.test", "2"}, Key{"raw", "1"}, Key{"set", "2"}
	for _, k := range []Key{a, b, d} {
		start(t, c, k, New)
	}
	if _, err := c.Begin(t.Context(), e, false); err != nil {
		t.Fatal(err)
	}
	finish(t, c, b, []byte("ok"))
	finish(t, c, d, nil)
	must(t, c.Close())
	info, err := os.Stat(name)
	must(t, err)
	if info.Mode().Perm() != 0o600 {
		t.Fatal("去重日志泄露")
	}
	raw, err := os.ReadFile(name)
	must(t, err)
	if !bytes.Contains(raw, []byte(`"r":""`)) {
		t.Fatal(string(raw))
	}
	must(t, os.WriteFile(name, append(raw, '{'), 0o600))
	c = open(t, name)
	start(t, c, a, Interrupted)
	if got := start(t, c, b, Completed); string(got) != "ok" {
		t.Fatal(got)
	}
	if got := start(t, c, d, Completed); len(got) > 0 {
		t.Fatal(got)
	}
	start(t, c, e, New)
	must(t, c.Close())
	raw, err = os.ReadFile(name)
	must(t, err)
	if bytes.Count(raw, []byte("\n")) != 4 {
		t.Fatalf("未重写: %s", raw)
	}
	must(t, os.WriteFile(name, append([]byte("{\n"), raw...), 0o600))
	if _, err = OpenFile(name); err == nil {
		t.Fatal("中间记录损坏")
	}
	if _, err = OpenFile(""); err == nil {
		t.Fatal("空路径")
	}
	if _, err = OpenFile(t.TempDir()); err == nil {
		t.Fatal("目录")
	}
	if _, err = OpenFile(filepath.Join(t.TempDir(), "no-parent", "book")); err == nil {
		t.Fatal("目录不存在")
	}
}

func TestJournalAppendFailure(t *testing.T) {
	for _, step := range []string{"begin", "done"} {
		t.Run(step, func(t *testing.T) {
			name := filepath.Join(t.TempDir(), "journal")
			c := open(t, name)
			k := Key{"a", "b"}
			if step == "done" {
				start(t, c, k, New)
			}
			j := c.journal
			must(t, j.file.Close())
			if step == "begin" {
				if _, err := c.Begin(t.Context(), k, true); err == nil {
					t.Fatal("应当写失败")
				}
			} else if _, err := c.Complete(t.Context(), k, []byte("200"), true); err == nil {
				t.Fatal("应当写失败")
			}
			if _, err := c.Begin(t.Context(), Key{"x", "y"}, true); err == nil {
				t.Fatal("应当截断失败")
			}
			must(t, j.open())
			if _, err := j.file.WriteAt(bytes.Repeat([]byte{'{'}, 512), j.offset); err != nil {
				t.Fatal(err)
			}
			if step == "begin" {
				finish(t, c, k, []byte("10000"))
			} else {
				if string(start(t, c, k, Completed)) != "200" {
					t.Fatal("应重放首次应答")
				}
				start(t, c, Key{"p", "q"}, New)
			}
			must(t, c.Close())
			c = open(t, name)
			if step == "begin" {
				if string(start(t, c, k, Completed)) != "10000" {
					t.Fatal("应记住错误应答")
				}
			} else {
				start(t, c, k, Interrupted)
			}
			must(t, c.Close())
		})
	}
}

func TestJournalRotate(t *testing.T) {
	name := filepath.Join(t.TempDir(), "journal")
	c := open(t, name)
	c.journal.offset = rotateSize
	k := Key{"a", "b"}
	start(t, c, k, New)
	if c.journal.offset >= rotateSize {
		t.Fatal("未重写")
	}
	finish(t, c, k, []byte("1"))
	must(t, c.Close())
	c = open(t, name)
	start(t, c, k, Completed)
	must(t, c.Close())
}

func TestJournalFormat(t *testing.T) {
	now := time.Unix(2_000_000, 0)
	for _, s := range []string{
		`{"v":2,"k":"m\nx","s":"begin","t":1}`,
		`{"v":1,"k":"m\nx","s":"done","t":1}`,
		`{"v":1,"k":"m","s":"begin","t":1}`,
		`{"v":1,"k":"m\nx","s":"done","r":"?","t":1}`,
		`{"v":1,"k":"m\nx","s":"future","t":1}`,
		strings.Repeat("X", maxLineBytes),
	} {
		if err := NewMemory().load(strings.NewReader(s+"\n"), now); err == nil {
			t.Fatal("损坏记录未被拒绝")
		}
	}
	c := NewMemory()
	const valid = `{"v":1,"k":"m\nx","s":"begin","t":1}
{"v":1,"k":"m\ny","s":"begin","t":4000000000}
`
	must(t, c.load(strings.NewReader(valid), now))
	if len(c.records) != 1 || !item(c.order.Front()).first.Equal(now) {
		t.Fatal("未处理过期或未来记录")
	}
	if _, err := encodeLine(&record{key: Key{"a\n", "b"}}); err == nil {
		t.Fatal("非法键")
	}
}

func FuzzJournal(f *testing.F) {
	f.Add([]byte("{\n"))
	f.Add([]byte(`{"v":1,"k":"m\nid","s":"done","t":1000,"r":"eA=="}
`))
	f.Add([]byte(`{"v":1,"k":"m\nid","s":"begin","t":1234}
{"v":1,"k":"m\nid","s":"done","t":1234,"r":""}
`))
	f.Fuzz(func(t *testing.T, b []byte) {
		now := time.Unix(30, 0)
		c := NewMemory()
		if err := c.load(bytes.NewReader(b), now); err != nil {
			return
		}
		var buf bytes.Buffer
		_, err := c.snapshot(&buf)
		must(t, err)
		restored := NewMemory()
		must(t, restored.load(&buf, now))
		if len(restored.records) != len(c.records) || restored.totalBytes != c.totalBytes {
			t.Fatal("重写改变内容")
		}
		for k, e := range c.records {
			v := restored.records[k]
			if v == nil || item(v).entry.Status != item(e).entry.Status || !bytes.Equal(item(e).entry.Reply, item(v).entry.Reply) {
				t.Fatal("执行记录丢失")
			}
		}
	})
}
