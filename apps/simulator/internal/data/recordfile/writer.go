// Package recordfile 以原子清单和按行压缩的设备记录交付运行结果。
package recordfile

import (
	"bufio"
	"compress/gzip"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/ledger"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/scenario"
	"github.com/linxin2429/Starling/pkg/clock"
	"github.com/linxin2429/Starling/pkg/idgen"
)

// Writer 在运行中每秒刷新连接事件，其余记录在结束时统一写出。
type Writer struct {
	root    *os.Root
	file    *os.File
	mu      sync.Mutex
	pending []ledger.Connection
	stop    chan struct{}
	stopped chan error
	joined  func() error
}

// Begin 以独占方式建立一个分片，同一运行的同一分片不能覆盖重试。
func Begin(dir string, run *ledger.Run, clk clock.Clock) (*Writer, error) {
	shard, err := scenario.ParseShard(run.Shard)
	if err != nil || !scenario.ValidName(run.ID) || run.Valid != nil {
		return nil, errors.New("新建分片的运行清单非法")
	}
	path := filepath.Join(dir, run.ID)
	if err := os.MkdirAll(path, 0o700); err != nil {
		return nil, err
	}
	name := filepath.Join(path, fmt.Sprintf("shard-%d", shard.Index))
	if err := os.Mkdir(name, 0o700); err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(name)
	if err != nil {
		return nil, err
	}
	f, err := root.OpenFile("connections.jsonl", os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return nil, errors.Join(err, root.Close())
	}
	if err := writeJSON(root, "run.json", run); err != nil {
		return nil, errors.Join(err, f.Close(), root.Close())
	}
	w := &Writer{root: root, file: f, stop: make(chan struct{}), stopped: make(chan error, 1)}
	w.joined = sync.OnceValue(func() error { close(w.stop); return <-w.stopped })
	go w.loop(clk)
	return w, nil
}

// Connection 只入内存，不在 SDK 回调内做文件 I/O。
func (w *Writer) Connection(c ledger.Connection) {
	w.mu.Lock()
	w.pending = append(w.pending, c)
	w.mu.Unlock()
}

func (w *Writer) loop(clk clock.Clock) {
	tick := clk.NewTicker(time.Second)
	defer tick.Stop()
	buf := bufio.NewWriterSize(w.file, 128<<10)
	flush := func() error {
		w.mu.Lock()
		rows := w.pending
		w.pending = nil
		w.mu.Unlock()
		if err := lines(buf, rows); err != nil {
			return err
		}
		return buf.Flush()
	}
	for {
		select {
		case <-tick.C():
			if err := flush(); err != nil {
				w.stopped <- errors.Join(err, w.file.Close())
				return
			}
		case <-w.stop:
			w.stopped <- errors.Join(flush(), w.file.Sync(), w.file.Close())
			return
		}
	}
}

// Close 结束连接事件的后台写入。异常退出时不补写完成标记。
func (w *Writer) Close() error { return errors.Join(w.joined(), w.root.Close()) }

// Finish 先持久化全部明细和报告，最后写入有效性结论，避免把异常退出误判成完整运行。
func (w *Writer) Finish(run *ledger.Run, report *ledger.Report, stats *ledger.Stats, devices []*ledger.Device) error {
	if run.Valid == nil {
		return errors.New("运行尚无有效性结论")
	}
	if err := w.joined(); err != nil {
		return err
	}
	files := []struct {
		name  string
		write func(io.Writer) error
	}{
		{"connections", w.compressConnections},
		{"uplink", func(out io.Writer) error {
			for _, d := range devices {
				if err := lines(out, d.Uplinks); err != nil {
					return err
				}
			}
			return nil
		}},
		{"downlinks", func(out io.Writer) error { return downlinks(out, devices) }},
		{"commands", func(out io.Writer) error { return lines(out, stats.Commands) }},
		{"samples", func(out io.Writer) error { return lines(out, stats.Samples) }},
		{"anomalies", func(out io.Writer) error { return lines(out, stats.Anomalies) }},
	}
	for _, f := range files {
		if err := archive(w.root, f.name+".jsonl.gz", f.write); err != nil {
			return err
		}
	}
	if err := w.root.Remove("connections.jsonl"); err != nil {
		return err
	}
	if err := writeJSON(w.root, "report.json", report); err != nil {
		return err
	}
	return writeJSON(w.root, "run.json", run)
}

func (w *Writer) compressConnections(out io.Writer) error {
	in, err := w.root.Open("connections.jsonl")
	if err != nil {
		return err
	}
	_, err = io.Copy(out, in)
	return errors.Join(err, in.Close())
}

func lines[T any](w io.Writer, rows []T) error {
	for i := range rows {
		if err := line(w, &rows[i]); err != nil {
			return err
		}
	}
	return nil
}

func line(w io.Writer, v any) error {
	if err := json.MarshalWrite(w, v, json.Deterministic(true)); err != nil {
		return err
	}
	_, err := io.WriteString(w, "\n")
	return err
}

func archive(root *os.Root, name string, write func(io.Writer) error) error {
	return atomicWrite(root, name, func(dst io.Writer) error {
		gz, err := gzip.NewWriterLevel(dst, gzip.BestSpeed)
		if err != nil {
			return err
		}
		buf := bufio.NewWriterSize(gz, 128<<10)
		return errors.Join(write(buf), buf.Flush(), gz.Close())
	})
}

func writeJSON(root *os.Root, name string, v any) error {
	return atomicWrite(root, name, func(dst io.Writer) error { return line(dst, v) })
}

func atomicWrite(root *os.Root, name string, write func(io.Writer) error) error {
	tmp := filepath.Join(filepath.Dir(name), "."+filepath.Base(name)+"."+idgen.NewString())
	f, err := root.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if err := errors.Join(write(f), f.Sync(), f.Close()); err != nil {
		return errors.Join(err, root.Remove(tmp))
	}
	if err := root.Rename(tmp, name); err != nil {
		return errors.Join(err, root.Remove(tmp))
	}
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

func downlinks(out io.Writer, devices []*ledger.Device) error {
	for _, d := range devices {
		for _, r := range d.Downlinks {
			if err := line(out, r); err != nil {
				return err
			}
		}
	}
	return nil
}
