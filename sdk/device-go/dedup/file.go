package dedup

import (
	"bufio"
	"crypto/rand"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	rotateSize   = 8 << 20
	maxLineBytes = 512 << 10
)

var errFormat = errors.New("dedup: 去重记录格式错误")

type journal struct {
	root   *os.Root
	name   string
	file   *os.File
	offset int64
	dirty  bool
}

type line struct {
	Version int     `json:"v"`
	Key     string  `json:"k"`
	Status  string  `json:"s"`
	Time    int64   `json:"t"`
	Reply   *[]byte `json:"r,omitzero"`
}

// OpenFile 打开或创建权限为 0600 的去重文件，重启时保留未过期的执行记录。
// 同一路径不允许多个客户端或进程同时打开。
func OpenFile(path string, opts ...Option) (*Cache, error) {
	if path == "" {
		return nil, errors.New("dedup: 缺少文件路径")
	}
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return nil, fmt.Errorf("dedup: 打开目录: %w", err)
	}
	j := &journal{name: filepath.Base(path), root: root}
	if err = j.open(); err != nil {
		return nil, errors.Join(err, j.close())
	}
	c := NewMemory(opts...)
	c.journal = j
	if err = c.load(j.file, time.Now()); err != nil {
		return nil, errors.Join(err, c.Close())
	}
	if err = c.rewrite(); err != nil {
		return nil, errors.Join(err, c.Close())
	}
	return c, nil
}

func (j *journal) open() error {
	if fi, err := j.root.Lstat(j.name); err == nil && !fi.Mode().IsRegular() {
		return errors.New("dedup: 只接受普通文件")
	}
	f, err := j.root.OpenFile(j.name, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return fmt.Errorf("dedup: 打开文件: %w", err)
	}
	j.file = f
	if err = f.Chmod(0o600); err != nil {
		return fmt.Errorf("dedup: 设置文件权限: %w", err)
	}
	return nil
}

func (j *journal) close() error {
	var err error
	if j.file != nil {
		err = j.file.Close()
	}
	return errors.Join(err, j.root.Close())
}

// 一条记录只有以换行结束才算写完。文件尾部可能包含上次掉电时未写完的记录。
func (c *Cache) load(src io.Reader, now time.Time) error {
	rd := bufio.NewReaderSize(src, maxLineBytes)
	for n := 1; ; n++ {
		b, err := rd.ReadSlice('\n')
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("dedup: 读取第 %d 行: %w", n, err)
		}
		r, err := parseLine(b, now)
		if err != nil {
			return fmt.Errorf("dedup: 第 %d 行: %w", n, err)
		}
		if now.Sub(r.first) >= lifetime {
			continue
		}
		c.restore(r)
	}
	c.evict()
	return nil
}

func (c *Cache) restore(r *record) {
	if e := c.records[r.key]; e != nil {
		old := item(e)
		if old.first.Equal(r.first) && r.entry.Status == Completed {
			c.totalBytes += len(r.entry.Reply) - len(old.entry.Reply)
			old.entry, old.onDisk = r.entry, r.onDisk
			return
		}
		c.remove(e)
	}
	c.insert(r)
}

func parseLine(b []byte, now time.Time) (*record, error) {
	var l line
	if json.Unmarshal(b, &l, json.RejectUnknownMembers(true)) != nil || l.Version != 1 || l.Time <= 0 {
		return nil, errFormat
	}
	method, id, ok := strings.Cut(l.Key, "\n")
	if !ok || method == "" || id == "" || strings.Contains(id, "\n") {
		return nil, errFormat
	}
	r := &record{key: Key{method, id}, first: time.UnixMilli(l.Time), durable: true}
	if r.first.After(now) {
		r.first = now
	}
	switch {
	case l.Status == "begin" && l.Reply == nil:
		r.entry.Status = Interrupted
	case l.Status == "done" && l.Reply != nil:
		r.entry = Entry{Status: Completed, Reply: *l.Reply}
	default:
		return nil, errFormat
	}
	r.onDisk = r.entry.Status
	return r, nil
}

func encodeLine(r *record) ([]byte, error) {
	l := line{Version: 1, Key: r.key.Method + "\n" + r.key.ID, Time: r.first.UnixMilli(), Status: "begin"}
	if r.key.Method == "" || r.key.ID == "" || strings.Count(l.Key, "\n") != 1 {
		return nil, errFormat
	}
	if r.entry.Status == Completed {
		l.Status = "done"
		l.Reply = &r.entry.Reply
	}
	b, err := json.Marshal(l)
	if err != nil || len(b) >= maxLineBytes {
		return nil, errFormat
	}
	return append(b, '\n'), nil
}

func (j *journal) append(r *record) error {
	b, err := encodeLine(r)
	if err != nil {
		return err
	}
	if j.dirty {
		if err = j.file.Truncate(j.offset); err != nil {
			return fmt.Errorf("dedup: 截断残行: %w", err)
		}
	}
	j.dirty = true
	if _, err = j.file.WriteAt(b, j.offset); err != nil {
		return fmt.Errorf("dedup: 追加: %w", err)
	}
	if err = j.file.Sync(); err != nil {
		return errors.Join(fmt.Errorf("dedup: 同步: %w", err), j.file.Truncate(j.offset))
	}
	j.dirty = false
	j.offset += int64(len(b))
	return nil
}

func (c *Cache) rewrite() (err error) {
	j := c.journal
	tmp := ".dedup-" + rand.Text()
	f, err := j.root.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("dedup: 创建临时文件: %w", err)
	}
	defer func() {
		if f != j.file {
			err = errors.Join(err, f.Close(), j.root.Remove(tmp))
		}
	}()
	n, err := c.snapshot(f)
	if err != nil {
		return err
	}
	if err = f.Sync(); err != nil {
		return fmt.Errorf("dedup: 同步快照: %w", err)
	}
	if err = j.root.Rename(tmp, j.name); err != nil {
		return fmt.Errorf("dedup: 替换快照: %w", err)
	}
	old := j.file
	j.file, j.offset, j.dirty = f, n, false
	return old.Close()
}

func (c *Cache) snapshot(dst io.Writer) (int64, error) {
	var offset int64
	for e := c.order.Front(); e != nil; e = e.Next() {
		// 快照只保留真正落盘的状态，避免重写将未同步的应答误作已完成。
		r := *item(e)
		if r.onDisk == New {
			continue
		}
		r.entry.Status = r.onDisk
		b, err := encodeLine(&r)
		if err != nil {
			return 0, err
		}
		if _, err = dst.Write(b); err != nil {
			return 0, fmt.Errorf("dedup: 重写记录: %w", err)
		}
		offset += int64(len(b))
	}
	return offset, nil
}

var _ Store = (*Cache)(nil)
