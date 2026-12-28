// Package credfile 将一次性凭据按批写入权限 0600 的 JSONL 文件，支持独占续写与共享读取。
package credfile

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"golang.org/x/sys/unix"

	"github.com/linxin2429/Starling/apps/simulator/internal/biz/provision"
	"github.com/linxin2429/Starling/apps/simulator/internal/biz/scenario"
	"github.com/linxin2429/Starling/pkg/idgen"
	"github.com/linxin2429/Starling/protocol/identity"
)

// Store 持有文件锁。必须在使用结束时调用 Close。
type Store struct {
	root     *os.Root
	file     *os.File
	manifest string
	write    bool
}

// Open 为 provision 创建或续建文件。其他命令只读打开，不创建任何文件。
func Open(path string, write bool) (*Store, error) {
	dir, name := filepath.Split(filepath.Clean(path))
	if dir == "" {
		dir = "."
	}
	flags, lock := os.O_RDONLY, unix.LOCK_SH
	if write {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, err
		}
		flags, lock = os.O_CREATE|os.O_RDWR|os.O_APPEND, unix.LOCK_EX
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	f, err := secureOpen(root, name, flags)
	if err != nil {
		return nil, errors.Join(err, root.Close())
	}
	if err = unix.Flock(int(f.Fd()), lock|unix.LOCK_NB); err != nil {
		return nil, errors.Join(fmt.Errorf("凭据文件正在使用: %w", err), f.Close(), root.Close())
	}
	return &Store{root: root, file: f, manifest: name + ".meta.json", write: write}, nil
}

func secureOpen(root *os.Root, name string, flags int) (*os.File, error) {
	f, err := root.OpenFile(name, flags|unix.O_NOFOLLOW|unix.O_NONBLOCK, 0o600)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	target, err := root.Lstat(name)
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	if !os.SameFile(target, info) {
		return nil, errors.Join(errors.New("凭据文件不允许符号链接"), f.Close())
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0o077 != 0 {
		return nil, errors.Join(errors.New("凭据必须是仅所有者可访问的普通文件"), f.Close())
	}
	return f, nil
}

// Close 关闭文件并释放锁。
func (s *Store) Close() error { return errors.Join(s.file.Close(), s.root.Close()) }

// Load 读取清单与完整记录。续写时只截去崩溃留下的最后一条不完整数据。
func (s *Store) Load() (*provision.Catalog, error) {
	c := &provision.Catalog{Devices: map[string][]provision.Credential{}}
	err := s.readMeta(&c.Meta)
	if err != nil {
		if !s.write || !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		info, statErr := s.file.Stat()
		if statErr != nil {
			return nil, statErr
		}
		if info.Size() != 0 {
			return nil, errors.New("已有凭据缺少产品清单")
		}
		return c, nil
	}
	products, err := productIndex(&c.Meta)
	if err != nil {
		return nil, err
	}
	if _, err = s.file.Seek(0, io.SeekStart); err != nil {
		return nil, err
	}
	r := bufio.NewReaderSize(s.file, 64<<10)
	ids := map[string]bool{}
	names := map[[2]string]bool{}
	var offset int64
	for line := 1; ; line++ {
		data, e := r.ReadSlice('\n')
		if errors.Is(e, io.EOF) {
			return c, s.repair(offset, len(data), c.Meta.Complete)
		}
		if e != nil {
			return nil, e
		}
		device, decodeErr := readDevice(data, products)
		if decodeErr != nil {
			return nil, fmt.Errorf("凭据文件第 %d 行: %w", line, decodeErr)
		}
		pair := [2]string{device.ProductID, device.DeviceName}
		if ids[device.DeviceID] || names[pair] {
			return nil, fmt.Errorf("凭据文件第 %d 行设备重复", line)
		}
		ids[device.DeviceID], names[pair] = true, true
		c.Devices[device.ProductID] = append(c.Devices[device.ProductID], device)
		offset += int64(len(data))
	}
}

func (s *Store) readMeta(meta *provision.Metadata) error {
	f, err := secureOpen(s.root, s.manifest, os.O_RDONLY)
	if err != nil {
		return err
	}
	defer f.Close()
	return json.UnmarshalRead(io.LimitReader(f, 1<<20), meta, json.RejectUnknownMembers(true))
}

func productIndex(meta *provision.Metadata) (map[string]*provision.Product, error) {
	if !scenario.ValidName(meta.Tag) {
		return nil, errors.New("凭据标签非法")
	}
	keys := map[scenario.Key]bool{}
	products := map[string]*provision.Product{}
	for i := range meta.Products {
		p := &meta.Products[i]
		if !validProduct(p) {
			return nil, fmt.Errorf("无效产品元数据 %d", i)
		}
		if keys[p.Key] || products[p.ProductID] != nil {
			return nil, errors.New("产品清单存在重复项")
		}
		keys[p.Key] = true
		products[p.ProductID] = p
	}
	return products, nil
}

func validProduct(p *provision.Product) bool {
	for _, value := range []string{p.ProductID, p.TenantID} {
		id, err := idgen.Parse(value)
		if err != nil || id == [16]byte{} || id.String() != value {
			return false
		}
	}
	return validVersion(p) && identity.ValidateProductKey(p.ProductKey) == nil &&
		scenario.Width(p.Profile) > 0 && p.DebounceMS >= 0 &&
		scenario.ValidAlias(p.Tenant) && scenario.ValidName(p.Product) &&
		(p.Auth == "" || p.Auth == "secret" || p.Auth == "x509")
}

func readDevice(data []byte, products map[string]*provision.Product) (provision.Credential, error) {
	var d provision.Credential
	if err := json.Unmarshal(data, &d, json.RejectUnknownMembers(true)); err != nil || !d.Valid() {
		return d, errors.New("凭据不完整或格式错误")
	}
	p := products[d.ProductID]
	if p == nil {
		return d, errors.New("产品清单中没有该产品")
	}
	if p.Auth == "" {
		p.Auth = d.Auth
	}
	if p.Auth != d.Auth {
		return d, errors.New("认证方式不匹配")
	}
	if d.Auth == "x509" && (!filepath.IsLocal(d.KeyPath) || !filepath.IsLocal(d.CertPath)) {
		return d, errors.New("证书路径必须位于凭据目录中")
	}
	return d, nil
}

func (s *Store) repair(offset int64, tail int, complete bool) error {
	if tail == 0 {
		return nil
	}
	if !s.write || complete {
		return errors.New("凭据末行不完整")
	}
	if err := s.file.Truncate(offset); err != nil {
		return err
	}
	return s.file.Sync()
}

// Append 同步写入整批凭据。在 Sync 成功前调用方不会建立下一批设备。
func (s *Store) Append(batch []provision.Credential) error {
	if !s.write {
		return os.ErrPermission
	}
	var buf bytes.Buffer
	for i := range batch {
		if !batch[i].Valid() {
			return errors.New("不能写入非法设备凭据")
		}
		if err := json.MarshalWrite(&buf, batch[i]); err != nil {
			return err
		}
		buf.WriteByte('\n')
	}
	if _, err := buf.WriteTo(s.file); err != nil {
		return err
	}
	return s.file.Sync()
}

// Commit 以同一目录内的原子更名替换清单，并同步目录项。
func (s *Store) Commit(meta provision.Metadata) error {
	if !s.write {
		return os.ErrPermission
	}
	b, err := json.Marshal(meta)
	if err != nil {
		return err
	}
	name := s.manifest + "." + idgen.NewString()
	if err := s.create(name, b); err != nil {
		return err
	}
	if err = s.root.Rename(name, s.manifest); err != nil {
		return errors.Join(err, s.root.Remove(name))
	}
	dir, err := s.root.Open(".")
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

func (s *Store) create(name string, data []byte) error {
	f, err := secureOpen(s.root, name, os.O_CREATE|os.O_EXCL|os.O_WRONLY)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err = errors.Join(err, f.Sync(), f.Close()); err != nil {
		return errors.Join(err, s.root.Remove(name))
	}
	return nil
}

// SavePair 校验证书与私钥匹配，拒绝覆盖既有文件。私钥不会写入 JSONL。
func (s *Store) SavePair(d *provision.Credential, cert, key []byte) error {
	if !s.write {
		return os.ErrPermission
	}
	id, err := idgen.Parse(d.DeviceID)
	if err != nil {
		return errors.New("设备 ID 非法")
	}
	if _, err = tls.X509KeyPair(cert, key); err != nil {
		return errors.New("设备证书和私钥不匹配")
	}
	certName, keyName := id.String()+".crt", id.String()+".key"
	if err := s.create(keyName, key); err != nil {
		return err
	}
	if err := s.create(certName, cert); err != nil {
		return errors.Join(err, s.root.Remove(keyName))
	}
	d.CertPath, d.KeyPath = certName, keyName
	return nil
}

// Pair 以受限的目录句柄读取证书与私钥。
func (s *Store) Pair(d *provision.Credential) (tls.Certificate, error) {
	cert, err := s.readPairFile(d.CertPath)
	if err != nil {
		return tls.Certificate{}, err
	}
	key, err := s.readPairFile(d.KeyPath)
	if err != nil {
		return tls.Certificate{}, err
	}
	return tls.X509KeyPair(cert, key)
}

// CheckCertificate 在任何设备开始拨号前检查证书是否属于此设备且仍在有效期内。
func (s *Store) CheckCertificate(d *provision.Credential, productKey string, now time.Time) error {
	pair, err := s.Pair(d)
	if err != nil {
		return err
	}
	leaf, err := x509.ParseCertificate(pair.Certificate[0])
	if err != nil || leaf.Subject.CommonName != identity.ClientID(productKey, d.DeviceName) ||
		now.Before(leaf.NotBefore) || now.After(leaf.NotAfter) {
		return errors.New("设备证书的身份或有效期错误")
	}
	return nil
}

func (s *Store) readPairFile(path string) ([]byte, error) {
	f, err := secureOpen(s.root, path, os.O_RDONLY)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(io.LimitReader(f, 64<<10))
}

func validVersion(p *provision.Product) bool {
	versionOK := p.ScriptVersion == 0
	if p.Profile == "raw4" {
		versionOK = p.ScriptVersion > 0
	}
	if p.Profile == "json2" {
		versionOK = versionOK && p.LateThresholdMS == scenario.SampleThreshold.Milliseconds()
	}
	return versionOK
}
