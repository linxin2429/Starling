package device

import (
	"context"
	"encoding/json/v2"
	"errors"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/linxin2429/Starling/sdk/device-go/dedup"
)

// 一台设备、一个计量服务、一个写进程。所有 add 请求共用同一个 meter。
type meter struct {
	mu       sync.Mutex
	root     *os.Root
	syncFile func(*os.File) error
}

type addition struct {
	Seq   int32 `json:"seq"`
	Delta int32 `json:"delta"`
}

type reading struct {
	addition
	Total int64 `json:"total"`
}

// 校验码仅用于发现存储损坏，无法发现整份旧快照被恢复。
type snapshot struct {
	Reading reading `json:"reading"`
	CRC     uint32  `json:"crc"`
}

func (r reading) checksum() (uint32, error) {
	b, err := json.Marshal(r)
	return crc32.ChecksumIEEE(b), err
}

// 只修改本地累计值，不调用无法与快照一起提交的外部设备。
func (m *meter) add(ctx context.Context, call ServiceCall) (any, error) {
	var a addition
	if err := json.Unmarshal(call.Params, &a, json.RejectUnknownMembers(true)); err != nil || a.Seq <= 0 || a.Delta <= 0 {
		return nil, Error(460, "需要正整数序号和增量")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// 上次可能已替换文件但目录同步失败。重读前先确认该替换。
	if err := m.syncDir(); err != nil {
		return nil, err
	}
	r, err := m.read()
	if err != nil {
		return nil, err
	}
	if a == r.addition {
		return r, nil
	}
	if a.Seq-1 != r.Seq {
		return nil, Error(10101, "请核对业务序号和增量")
	}
	next := reading{addition: a, Total: r.Total + int64(a.Delta)}
	if err := m.save(next); err != nil {
		return nil, err
	}
	return next, nil
}

func (m *meter) syncDir() error {
	dir, err := m.root.Open(".")
	if err != nil {
		return err
	}
	return errors.Join(m.syncFile(dir), dir.Close())
}

// 装机时单独创建零值快照。缺文件、格式损坏或总量不合理都须停写核账。
func (m *meter) read() (reading, error) {
	f, err := m.root.Open("meter.json")
	if err != nil {
		return reading{}, err
	}
	b, err := io.ReadAll(io.LimitReader(f, 129))
	if err := errors.Join(err, f.Close()); err != nil {
		return reading{}, err
	}
	var s snapshot
	if len(b) > 128 {
		return reading{}, errors.New("计量快照过大")
	}
	if err := json.Unmarshal(b, &s, json.RejectUnknownMembers(true)); err != nil {
		return reading{}, err
	}
	r := s.Reading
	crc, err := r.checksum()
	if err != nil {
		return reading{}, err
	}
	if crc != s.CRC {
		return reading{}, errors.New("计量快照损坏")
	}
	if r == (reading{}) {
		return r, nil
	}
	// 每个序号的增量均为正的 int32，累计值不会溢出 int64。
	previous := r.Total - int64(r.Delta)
	if r.Seq <= 0 || r.Delta <= 0 || r.Total < int64(r.Delta) ||
		previous < int64(r.Seq-1) || previous > int64(r.Seq-1)*math.MaxInt32 {
		return reading{}, errors.New("计量快照不一致")
	}
	return r, nil
}

func (m *meter) save(r reading) error {
	crc, err := r.checksum()
	if err != nil {
		return err
	}
	data, err := json.Marshal(snapshot{Reading: r, CRC: crc})
	if err != nil {
		return err
	}
	// 独占目录中可能留下上次未完成的临时文件，不能用它恢复计量值。
	const tmp = "meter.next"
	if err := m.root.Remove(tmp); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	f, err := m.root.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err = f.Write(data); err == nil {
		err = m.syncFile(f)
	}
	if err = errors.Join(err, f.Close()); err == nil {
		err = m.root.Rename(tmp, "meter.json")
	}
	if err != nil {
		return errors.Join(err, m.root.Remove(tmp))
	}
	return m.syncDir()
}

func openMeter(t *testing.T, name string) *meter {
	t.Helper()
	dir, err := os.OpenRoot(name)
	must(t, err)
	t.Cleanup(func() { must(t, dir.Close()) })
	return &meter{root: dir, syncFile: (*os.File).Sync}
}

func newMeter(t *testing.T) *meter {
	t.Helper()
	m := openMeter(t, t.TempDir())
	must(t, m.save(reading{}))
	return m
}

func TestBusinessSequenceReplay(t *testing.T) {
	both(t, func(t *testing.T, proto string) {
		m := newMeter(t)
		var called atomic.Int32
		cache := dedup.NewMemory(dedup.WithLimits(1, 4096))
		f := setup(t, config(proto), WithDedupStore(cache))
		must(t, f.HandleService("add", func(ctx context.Context, call ServiceCall) (any, error) {
			called.Add(1)
			return m.add(ctx, call)
		}))
		f.start()
		p := f.online()
		const name = system + "thing/service/add"
		const input = `{"seq":1,"delta":1}`
		command(t, p, name, "a", input)
		first := answer(t, p, name, "a", 200)
		if string(first.Data) != `{"seq":1,"delta":1,"total":1}` {
			t.Fatalf("首次累加错误 %s", first.Data)
		}
		command(t, p, name, "b", input)
		answer(t, p, name, "b", 200)
		command(t, p, name, "a", input)
		second := answer(t, p, name, "a", 200)
		if string(second.Data) != string(first.Data) {
			t.Errorf("淘汰后重复执行，首次 %s，重试 %s", first.Data, second.Data)
		}
		f.stop(p)
		<-time.After(10 * time.Minute)
		f.start()
		p = f.online()
		command(t, p, name, "a", input)
		third := answer(t, p, name, "a", 200)
		if string(third.Data) != string(first.Data) {
			t.Errorf("跨过缓存窗口重复执行，首次 %s，重试 %s", first.Data, third.Data)
		}
		if called.Load() != 4 {
			t.Fatalf("未触发预期的缓存失效，调用次数 %d", called.Load())
		}
		f.stop(p)
	})
}

func TestBusinessSequenceSyncFailure(t *testing.T) {
	for _, tc := range []struct {
		name  string
		fail  int
		total int64
	}{{"同步临时文件", 2, 0}, {"替换后同步目录", 3, 7}} {
		t.Run(tc.name, func(t *testing.T) {
			path := t.TempDir()
			call := ServiceCall{Params: []byte(`{"seq":1,"delta":7}`)}
			t.Run("首次处理", func(t *testing.T) {
				m := openMeter(t, path)
				must(t, m.save(reading{}))
				fault := errors.New("同步失败")
				var syncs int
				m.syncFile = func(f *os.File) error {
					syncs++
					if syncs == tc.fail {
						return fault
					}
					return f.Sync()
				}
				if got, err := m.add(t.Context(), call); !errors.Is(err, fault) || got != nil {
					t.Fatalf("写入失败时返回 %v，%v", got, err)
				}
				if _, err := m.root.Stat("meter.next"); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("临时文件未清理，%v", err)
				}
			})
			m := openMeter(t, path)
			s, err := m.read()
			must(t, err)
			if s.Total != tc.total {
				t.Fatalf("故障后读回 %v", s)
			}
			// 上次在替换临时文件前断电。不能用残留文件恢复。
			must(t, m.root.WriteFile("meter.next", []byte("{"), 0o600))
			got, err := m.add(t.Context(), call)
			must(t, err)
			if got != (reading{Seq: 1, Delta: 7, Total: 7}) {
				t.Fatalf("提交结果未知后重复计量 %v", got)
			}
		})
	}
}

func TestBusinessSequenceTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := newMeter(t)
		f := setup(t, config(MQTT5))
		release := make(chan struct{})
		var once sync.Once
		m.syncFile = func(file *os.File) error {
			if filepath.Base(file.Name()) == "meter.next" {
				once.Do(func() { <-release })
			}
			return file.Sync()
		}
		started := make(chan struct{})
		must(t, f.HandleService("add", func(ctx context.Context, c ServiceCall) (any, error) {
			if c.ID == "b" {
				close(started)
			}
			return m.add(ctx, c)
		}, WithHandlerTimeout(time.Second)))
		f.start()
		p := f.online()
		const name = system + "thing/service/add"
		const input = `{"seq":1,"delta":2}`
		command(t, p, name, "a", input)
		answer(t, p, name, "a", 504)
		command(t, p, name, "b", input)
		<-started
		close(release)
		got := answer(t, p, name, "b", 200)
		if string(got.Data) != `{"seq":1,"delta":2,"total":2}` {
			t.Fatalf("504 后迟到提交与新请求重复计量 %s", got.Data)
		}
		command(t, p, name, "a", input)
		answer(t, p, name, "a", 504)
		f.stop(p)
	})
}

func TestBusinessSequenceInterrupted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const name = system + "thing/service/add"
		const input = `{"seq":1,"delta":7}`
		m := newMeter(t)
		path := filepath.Join(t.TempDir(), "dedup")
		cache, err := dedup.OpenFile(path)
		must(t, err)
		// 业务已经提交，SDK 写完成记录时失败。
		f := setup(t, config(MQTT5), WithDedupStore(failWrite{Store: cache}))
		must(t, f.HandleService("add", m.add))
		f.start()
		p := f.online()
		command(t, p, name, "a", input)
		first := answer(t, p, name, "a", 200)
		f.stop(p)
		must(t, cache.Close())

		// 重启后旧 id 只剩开始记录。另一个传输 id 带同一业务序号，可以核实已提交结果。
		cache, err = dedup.OpenFile(path)
		must(t, err)
		f = setup(t, config(MQTT5), WithDedupStore(cache))
		must(t, f.HandleService("add", openMeter(t, m.root.Name()).add))
		f.start()
		p = f.online()
		command(t, p, name, "a", input)
		answer(t, p, name, "a", 10001)
		command(t, p, name, "b", input)
		got := answer(t, p, name, "b", 200)
		if string(got.Data) != string(first.Data) {
			t.Fatalf("重启后重新计量 %s", got.Data)
		}
		f.stop(p)
		must(t, cache.Close())
	})
}

func TestBusinessSequenceRejects(t *testing.T) {
	m := newMeter(t)
	run := func(params string, ok bool) {
		t.Helper()
		got, err := m.add(t.Context(), ServiceCall{Params: []byte(params)})
		if (err == nil) != ok {
			t.Fatalf("输入 %s，结果 %v，错误 %v", params, got, err)
		}
	}
	const first = `{"seq":1,"delta":2}`
	run(`{"seq":1,"delta":0}`, false)
	run(first, true)
	run(`{"seq":1,"delta":3}`, false)
	run(`{"seq":3,"delta":5}`, false)
	run(`{"seq":2,"delta":5}`, true)
	run(first, false)
	s, err := m.read()
	must(t, err)
	if s != (reading{Seq: 2, Delta: 5, Total: 7}) {
		t.Fatal(s)
	}
	must(t, m.root.WriteFile("meter.json", []byte(`{"reading":{"seq":1,"delta":2,"total":2},"crc":1}`), 0o600))
	run(first, false)
	must(t, m.root.Remove("meter.json"))
	run(first, false)
}
