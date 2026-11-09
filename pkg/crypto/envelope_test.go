package crypto

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/dengxinlin/iot-platform/pkg/clock"
)

// countingKMS 统计 KMS 调用次数，可注入错误。
type countingKMS struct {
	KMS
	generate, unwrap atomic.Int32
	failGenerate     error
	failUnwrap       error
	failRewrap       error
	failCurrent      error
	staleRewrap      bool // Rewrap 时不升级版本（模拟异常 KMS）
}

func (c *countingKMS) GenerateDataKey(ctx context.Context, aad []byte) ([]byte, []byte, error) {
	c.generate.Add(1)
	if c.failGenerate != nil {
		return nil, nil, c.failGenerate
	}
	return c.KMS.GenerateDataKey(ctx, aad)
}

func (c *countingKMS) Unwrap(ctx context.Context, wrapped, aad []byte) ([]byte, error) {
	c.unwrap.Add(1)
	if c.failUnwrap != nil {
		return nil, c.failUnwrap
	}
	return c.KMS.Unwrap(ctx, wrapped, aad)
}

func (c *countingKMS) Rewrap(ctx context.Context, wrapped, aad []byte) ([]byte, error) {
	if c.failRewrap != nil {
		return nil, c.failRewrap
	}
	if c.staleRewrap {
		return wrapped, nil
	}
	return c.KMS.Rewrap(ctx, wrapped, aad)
}

func (c *countingKMS) CurrentVersion(ctx context.Context) (uint32, error) {
	if c.failCurrent != nil {
		return 0, c.failCurrent
	}
	return c.KMS.CurrentVersion(ctx)
}

var testStart = time.Date(2026, 11, 8, 0, 0, 0, 0, time.UTC)

func localKMS(t *testing.T, primary uint32) KMS {
	t.Helper()
	keys := map[uint32][]byte{}
	for v := uint32(1); v <= primary; v++ {
		keys[v] = testKey(byte(v))
	}
	kr, err := NewKeyring(primary, keys)
	require.NoError(t, err)
	return NewLocalKMS(kr)
}

func newTestEnvelope(t *testing.T, kms KMS, store DEKStore, clk clock.Clock) *Envelope {
	t.Helper()
	e, err := NewEnvelope(kms, store, clk, DefaultEnvelopeConfig())
	require.NoError(t, err)
	return e
}

func aadFor(tenant, row string) AAD {
	return AAD{TenantID: tenant, Table: "devices", Column: "secret", RowID: row}
}

func TestEnvelopeRoundTripAndBinding(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := NewMemoryDEKStore()
	e := newTestEnvelope(t, localKMS(t, 1), store, clock.NewFake(testStart))

	aad := aadFor("t1", "r1")
	ct, ver, err := e.Encrypt(ctx, aad, []byte("device-secret"))
	require.NoError(t, err)
	assert.Equal(t, uint32(1), ver)
	kv, err := CiphertextVersion(ct)
	require.NoError(t, err)
	assert.Equal(t, ver, kv)

	pt, err := e.Decrypt(ctx, aad, ct)
	require.NoError(t, err)
	assert.Equal(t, []byte("device-secret"), pt)

	d, err := store.Current(ctx, "t1")
	require.NoError(t, err)
	assert.Equal(t, uint32(1), d.KEKVersion)
	assert.Equal(t, testStart, d.CreatedAt)

	// AAD 任一字段不同都无法解密（防止密文被挪到其他行、列、表）
	for name, other := range map[string]AAD{
		"row":    aadFor("t1", "r2"),
		"column": {TenantID: "t1", Table: "devices", Column: "token", RowID: "r1"},
		"table":  {TenantID: "t1", Table: "products", Column: "secret", RowID: "r1"},
	} {
		_, err := e.Decrypt(ctx, other, ct)
		assert.ErrorIs(t, err, ErrDecrypt, name)
	}
	// 其他租户：该租户没有对应版本的 DEK，或 DEK 不同
	_, _, err = e.Encrypt(ctx, aadFor("t2", "r1"), []byte("x"))
	require.NoError(t, err)
	_, err = e.Decrypt(ctx, aadFor("t2", "r1"), ct)
	require.ErrorIs(t, err, ErrDecrypt, "租户 t2 的 DEK 不能解密 t1 的密文")
	_, err = e.Decrypt(ctx, aadFor("t3", "r1"), ct)
	require.ErrorIs(t, err, ErrDEKNotFound)

	_, _, err = e.Encrypt(ctx, AAD{TenantID: "t1"}, []byte("x"))
	require.ErrorIs(t, err, ErrInvalidAAD)
	_, err = e.Decrypt(ctx, AAD{}, ct)
	require.ErrorIs(t, err, ErrInvalidAAD)
	_, err = e.Decrypt(ctx, aad, []byte("short"))
	require.ErrorIs(t, err, ErrCiphertextMalformed)
	zero := bytes.Clone(ct)
	zero[1], zero[2], zero[3], zero[4] = 0, 0, 0, 0
	_, err = e.Decrypt(ctx, aad, zero)
	require.ErrorIs(t, err, ErrCiphertextMalformed, "版本 0 非法")
}

func TestEnvelopeConcurrentCreateUsesSingleDEK(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := NewMemoryDEKStore()
	kms := localKMS(t, 1)
	// 两个实例共享同一个 store，模拟多副本并发首次加密
	e1 := newTestEnvelope(t, kms, store, clock.NewFake(testStart))
	e2 := newTestEnvelope(t, kms, store, clock.NewFake(testStart))
	var g errgroup.Group
	var mu sync.Mutex
	cts := make([][]byte, 0, 32)
	for i := range 32 {
		e := e1
		if i%2 == 1 {
			e = e2
		}
		g.Go(func() error {
			ct, _, err := e.Encrypt(ctx, aadFor("t1", "r"), []byte("v"))
			mu.Lock()
			cts = append(cts, ct)
			mu.Unlock()
			return err
		})
	}
	require.NoError(t, g.Wait())
	stale, err := store.ListStale(ctx, 99, 0)
	require.NoError(t, err)
	assert.Len(t, stale, 1, "只创建一个 DEK")
	for _, ct := range cts {
		_, err := e1.Decrypt(ctx, aadFor("t1", "r"), ct)
		require.NoError(t, err)
		_, err = e2.Decrypt(ctx, aadFor("t1", "r"), ct)
		require.NoError(t, err)
	}
}

func TestEnvelopeRotateAndReencrypt(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newTestEnvelope(t, localKMS(t, 1), NewMemoryDEKStore(), clock.NewFake(testStart))
	aad := aadFor("t1", "r1")

	v, err := e.RotateDEK(ctx, "t1")
	require.NoError(t, err)
	assert.Equal(t, uint32(1), v, "租户没有 DEK 时轮换即创建版本 1")
	ct1, _, err := e.Encrypt(ctx, aad, []byte("s"))
	require.NoError(t, err)

	v, err = e.RotateDEK(ctx, "t1")
	require.NoError(t, err)
	assert.Equal(t, uint32(2), v)

	need, err := e.NeedsReencrypt(ctx, "t1", ct1)
	require.NoError(t, err)
	assert.True(t, need)
	ct2, v2, err := e.Reencrypt(ctx, aad, ct1)
	require.NoError(t, err)
	assert.Equal(t, uint32(2), v2)
	need, err = e.NeedsReencrypt(ctx, "t1", ct2)
	require.NoError(t, err)
	assert.False(t, need)
	pt, err := e.Decrypt(ctx, aad, ct1)
	require.NoError(t, err, "旧版本仍可解密")
	assert.Equal(t, []byte("s"), pt)

	_, err = e.NeedsReencrypt(ctx, "t1", []byte("bad"))
	require.ErrorIs(t, err, ErrCiphertextMalformed)
	_, _, err = e.Reencrypt(ctx, aadFor("t1", "other"), ct1)
	require.ErrorIs(t, err, ErrDecrypt)
	_, err = e.RotateDEK(ctx, "")
	require.ErrorIs(t, err, ErrInvalidAAD)
}

func TestEnvelopeRewrapAfterKEKRotation(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := NewMemoryDEKStore()
	old := newTestEnvelope(t, localKMS(t, 1), store, clock.NewFake(testStart))
	cts := map[string][]byte{}
	for _, tenant := range []string{"t1", "t2", "t3"} {
		ct, _, err := old.Encrypt(ctx, aadFor(tenant, "r"), []byte(tenant))
		require.NoError(t, err)
		cts[tenant] = ct
	}
	_, err := old.RotateDEK(ctx, "t1")
	require.NoError(t, err)

	// KEK 轮换到版本 2
	e := newTestEnvelope(t, localKMS(t, 2), store, clock.NewFake(testStart))
	n, err := e.RewrapDEKs(ctx, 2)
	require.NoError(t, err)
	assert.Equal(t, 4, n)
	stale, err := store.ListStale(ctx, 2, 0)
	require.NoError(t, err)
	assert.Empty(t, stale)
	n, err = e.RewrapDEKs(ctx, 2)
	require.NoError(t, err)
	assert.Zero(t, n, "重复执行无副作用")

	for tenant, ct := range cts {
		pt, err := e.Decrypt(ctx, aadFor(tenant, "r"), ct)
		require.NoError(t, err)
		assert.Equal(t, []byte(tenant), pt)
	}
	_, err = e.RewrapDEKs(ctx, 0)
	require.Error(t, err)
}

func TestEnvelopeRewrapErrors(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := NewMemoryDEKStore()
	_, _, err := newTestEnvelope(t, localKMS(t, 1), store, clock.NewFake(testStart)).
		Encrypt(ctx, aadFor("t1", "r"), []byte("x"))
	require.NoError(t, err)

	boom := errors.New("boom")
	tests := []struct {
		name string
		kms  *countingKMS
	}{
		{name: "current", kms: &countingKMS{KMS: localKMS(t, 2), failCurrent: boom}},
		{name: "rewrap", kms: &countingKMS{KMS: localKMS(t, 2), failRewrap: boom}},
		{name: "stale", kms: &countingKMS{KMS: localKMS(t, 2), staleRewrap: true}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			e := newTestEnvelope(t, tt.kms, store, clock.NewFake(testStart))
			_, err := e.RewrapDEKs(ctx, 10)
			assert.Error(t, err)
		})
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	e := newTestEnvelope(t, localKMS(t, 2), store, clock.NewFake(testStart))
	_, err = e.RewrapDEKs(canceled, 10)
	require.ErrorIs(t, err, context.Canceled)
}

func TestEnvelopeCache(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	clk := clock.NewFake(testStart)
	store := NewMemoryDEKStore()
	kms := &countingKMS{KMS: localKMS(t, 1)}
	e, err := NewEnvelope(kms, store, clk, EnvelopeConfig{CacheSize: 2, CacheTTL: time.Minute, LoadTimeout: time.Second})
	require.NoError(t, err)

	ct, _, err := e.Encrypt(ctx, aadFor("t1", "r"), []byte("x"))
	require.NoError(t, err)
	assert.Equal(t, int32(1), kms.generate.Load())
	for range 3 {
		_, err = e.Decrypt(ctx, aadFor("t1", "r"), ct)
		require.NoError(t, err)
	}
	assert.Zero(t, kms.unwrap.Load(), "新建的 DEK 直接进入缓存")

	clk.Advance(time.Minute)
	_, err = e.Decrypt(ctx, aadFor("t1", "r"), ct)
	require.NoError(t, err)
	assert.Equal(t, int32(1), kms.unwrap.Load(), "过期后重新 Unwrap")

	// 容量上限：写入更多租户后，最久未用的条目被淘汰
	for _, tenant := range []string{"t2", "t3"} {
		_, _, err = e.Encrypt(ctx, aadFor(tenant, "r"), []byte("x"))
		require.NoError(t, err)
	}
	assert.Equal(t, 2, e.cache.count())

	// 新实例：缓存为空，从 store 读取并 Unwrap
	kms2 := &countingKMS{KMS: localKMS(t, 1)}
	e2 := newTestEnvelope(t, kms2, store, clk)
	_, _, err = e2.Encrypt(ctx, aadFor("t1", "r2"), []byte("y"))
	require.NoError(t, err)
	assert.Zero(t, kms2.generate.Load())
	assert.Equal(t, int32(1), kms2.unwrap.Load())
}

// failingStore 注入 DEKStore 错误。
type failingStore struct {
	*MemoryDEKStore
	current, get, create, update, list error
}

func (f *failingStore) Current(ctx context.Context, tenantID string) (*WrappedDEK, error) {
	if f.current != nil {
		return nil, f.current
	}
	return f.MemoryDEKStore.Current(ctx, tenantID)
}

func (f *failingStore) Get(ctx context.Context, tenantID string, v uint32) (*WrappedDEK, error) {
	if f.get != nil {
		return nil, f.get
	}
	return f.MemoryDEKStore.Get(ctx, tenantID, v)
}

func (f *failingStore) Create(ctx context.Context, d *WrappedDEK) error {
	if f.create != nil {
		return f.create
	}
	return f.MemoryDEKStore.Create(ctx, d)
}

func (f *failingStore) UpdateWrapped(ctx context.Context, tenantID string, v uint32, w []byte, kv uint32) error {
	if f.update != nil {
		return f.update
	}
	return f.MemoryDEKStore.UpdateWrapped(ctx, tenantID, v, w, kv)
}

func (f *failingStore) ListStale(ctx context.Context, kv uint32, limit int) ([]*WrappedDEK, error) {
	if f.list != nil {
		return nil, f.list
	}
	return f.MemoryDEKStore.ListStale(ctx, kv, limit)
}

func TestEnvelopeDependencyErrors(t *testing.T) {
	t.Parallel()
	boom := errors.New("boom")
	tests := []struct {
		name string
		run  func(t *testing.T) error
	}{
		{name: "current_store", run: func(t *testing.T) error {
			e := newTestEnvelope(t, localKMS(t, 1), &failingStore{MemoryDEKStore: NewMemoryDEKStore(), current: boom},
				clock.NewFake(testStart))
			_, _, err := e.Encrypt(t.Context(), aadFor("t1", "r"), nil)
			return err
		}},
		{name: "create_store", run: func(t *testing.T) error {
			e := newTestEnvelope(t, localKMS(t, 1), &failingStore{MemoryDEKStore: NewMemoryDEKStore(), create: boom},
				clock.NewFake(testStart))
			_, _, err := e.Encrypt(t.Context(), aadFor("t1", "r"), nil)
			return err
		}},
		{name: "create_conflict_get", run: func(t *testing.T) error {
			e := newTestEnvelope(t, localKMS(t, 1), &failingStore{
				MemoryDEKStore: NewMemoryDEKStore(), create: ErrDEKExists, get: boom,
			}, clock.NewFake(testStart))
			_, _, err := e.Encrypt(t.Context(), aadFor("t1", "r"), nil)
			return err
		}},
		{name: "generate", run: func(t *testing.T) error {
			e := newTestEnvelope(t, &countingKMS{KMS: localKMS(t, 1), failGenerate: boom}, NewMemoryDEKStore(),
				clock.NewFake(testStart))
			_, _, err := e.Encrypt(t.Context(), aadFor("t1", "r"), nil)
			return err
		}},
		{name: "unwrap", run: func(t *testing.T) error {
			e := newTestEnvelope(t, &countingKMS{KMS: localKMS(t, 1), failUnwrap: boom}, seeded1(t),
				clock.NewFake(testStart))
			_, _, err := e.Encrypt(t.Context(), aadFor("t1", "r"), nil)
			return err
		}},
		{name: "rotate_current", run: func(t *testing.T) error {
			e := newTestEnvelope(t, localKMS(t, 1), &failingStore{MemoryDEKStore: NewMemoryDEKStore(), current: boom},
				clock.NewFake(testStart))
			_, err := e.RotateDEK(t.Context(), "t1")
			return err
		}},
		{name: "rotate_create", run: func(t *testing.T) error {
			e := newTestEnvelope(t, localKMS(t, 1), &failingStore{MemoryDEKStore: NewMemoryDEKStore(), create: boom},
				clock.NewFake(testStart))
			_, err := e.RotateDEK(t.Context(), "t1")
			return err
		}},
		{name: "needs_reencrypt", run: func(t *testing.T) error {
			e := newTestEnvelope(t, localKMS(t, 1), &failingStore{MemoryDEKStore: NewMemoryDEKStore(), current: boom},
				clock.NewFake(testStart))
			_, err := e.NeedsReencrypt(t.Context(), "t1", localKMS(t, 1).(*LocalKMS).keyring.Encrypt(nil, nil))
			return err
		}},
		{name: "rewrap_list", run: func(t *testing.T) error {
			e := newTestEnvelope(t, localKMS(t, 2), &failingStore{MemoryDEKStore: seeded1(t), list: boom},
				clock.NewFake(testStart))
			_, err := e.RewrapDEKs(t.Context(), 10)
			return err
		}},
		{name: "rewrap_update", run: func(t *testing.T) error {
			e := newTestEnvelope(t, localKMS(t, 2), &failingStore{MemoryDEKStore: seeded1(t), update: boom},
				clock.NewFake(testStart))
			_, err := e.RewrapDEKs(t.Context(), 10)
			return err
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.ErrorIs(t, tt.run(t), boom)
		})
	}
}

func TestEnvelopeCreateConflictUsesExisting(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	inner := seeded1(t)
	// Current 报告不存在（模拟读到旧快照），Create 冲突后应读取已存在的版本 1
	store := &failingStore{MemoryDEKStore: inner, current: ErrDEKNotFound}
	e := newTestEnvelope(t, localKMS(t, 1), store, clock.NewFake(testStart))
	ct, v, err := e.Encrypt(ctx, aadFor("t1", "r2"), []byte("y"))
	require.NoError(t, err)
	assert.Equal(t, uint32(1), v)
	other := newTestEnvelope(t, localKMS(t, 1), inner, clock.NewFake(testStart))
	pt, err := other.Decrypt(ctx, aadFor("t1", "r2"), ct)
	require.NoError(t, err)
	assert.Equal(t, []byte("y"), pt)
}

func seeded1(t *testing.T) *MemoryDEKStore {
	t.Helper()
	m := NewMemoryDEKStore()
	_, _, err := newTestEnvelope(t, localKMS(t, 1), m, clock.NewFake(testStart)).
		Encrypt(t.Context(), aadFor("t1", "r"), []byte("x"))
	require.NoError(t, err)
	return m
}

func TestNewEnvelopeValidation(t *testing.T) {
	t.Parallel()
	kms, store, clk := localKMS(t, 1), NewMemoryDEKStore(), clock.NewFake(testStart)
	_, err := NewEnvelope(nil, store, clk, DefaultEnvelopeConfig())
	require.Error(t, err)
	_, err = NewEnvelope(kms, store, clk, EnvelopeConfig{})
	require.Error(t, err)
	_, err = NewEnvelope(kms, store, clk, EnvelopeConfig{CacheSize: 1, CacheTTL: time.Minute})
	require.Error(t, err, "加载超时必须为正数")
}

func TestMemoryDEKStore(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	m := NewMemoryDEKStore()
	_, err := m.Current(ctx, "t1")
	require.ErrorIs(t, err, ErrDEKNotFound)
	d := &WrappedDEK{TenantID: "t1", Version: 1, Wrapped: []byte("w1"), KEKVersion: 1}
	require.NoError(t, m.Create(ctx, d))
	require.ErrorIs(t, m.Create(ctx, d), ErrDEKExists)
	d.Wrapped[0] = 'X'
	got, err := m.Get(ctx, "t1", 1)
	require.NoError(t, err)
	assert.Equal(t, []byte("w1"), got.Wrapped, "边界复制")
	require.NoError(t, m.Create(ctx, &WrappedDEK{TenantID: "t1", Version: 2, Wrapped: []byte("w2"), KEKVersion: 2}))
	cur, err := m.Current(ctx, "t1")
	require.NoError(t, err)
	assert.Equal(t, uint32(2), cur.Version)
	_, err = m.Get(ctx, "t1", 3)
	require.ErrorIs(t, err, ErrDEKNotFound)
	require.ErrorIs(t, m.UpdateWrapped(ctx, "t1", 3, nil, 1), ErrDEKNotFound)
	require.NoError(t, m.UpdateWrapped(ctx, "t1", 1, []byte("w1b"), 3))
	stale, err := m.ListStale(ctx, 3, 1)
	require.NoError(t, err)
	require.Len(t, stale, 1)
	assert.Equal(t, uint32(2), stale[0].Version)
}

func TestEnvelopeNeedsReencryptValidation(t *testing.T) {
	t.Parallel()
	store := NewMemoryDEKStore()
	e := newTestEnvelope(t, localKMS(t, 1), store, clock.NewFake(testStart))
	aead, err := newAEAD(testKey(9))
	require.NoError(t, err)
	tests := []struct {
		name    string
		tenant  string
		ct      []byte
		wantErr error
	}{
		{name: "empty_tenant", tenant: "", ct: seal(aead, 1, nil, nil), wantErr: ErrInvalidAAD},
		{name: "version_zero", tenant: "t1", ct: seal(aead, 0, nil, nil), wantErr: ErrCiphertextMalformed},
		{name: "malformed", tenant: "t1", ct: []byte("bad"), wantErr: ErrCiphertextMalformed},
		{name: "tenant_without_dek", tenant: "t1", ct: seal(aead, 1, nil, nil), wantErr: ErrDEKNotFound},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := e.NeedsReencrypt(t.Context(), tt.tenant, tt.ct)
			require.ErrorIs(t, err, tt.wantErr)
		})
	}
	for _, tenant := range []string{"", "t1"} {
		_, err := store.Current(t.Context(), tenant)
		require.ErrorIs(t, err, ErrDEKNotFound, "NeedsReencrypt 不得创建 DEK（tenant=%q）", tenant)
	}
}

// gatedStore 让第一次 Current 先读取快照，再阻塞到 release 关闭，模拟慢读取；
// 返回前检查 ctx，若加载 ctx 跟随调用方被取消则失败。
type gatedStore struct {
	*MemoryDEKStore
	once    sync.Once
	started chan struct{}
	release chan struct{}
}

func newGatedStore(inner *MemoryDEKStore) *gatedStore {
	return &gatedStore{MemoryDEKStore: inner, started: make(chan struct{}), release: make(chan struct{})}
}

func (g *gatedStore) Current(ctx context.Context, tenantID string) (*WrappedDEK, error) {
	d, err := g.MemoryDEKStore.Current(ctx, tenantID)
	first := false
	g.once.Do(func() { first = true })
	if first {
		close(g.started)
		<-g.release
		if cerr := ctx.Err(); cerr != nil {
			return nil, cerr
		}
	}
	return d, err
}

// 回归：首个调用方取消不影响合并进来的加载，加载完成后其他调用直接可用。
func TestEnvelopeLoadDetachedFromCaller(t *testing.T) {
	t.Parallel()
	store := newGatedStore(seeded1(t))
	kms := &countingKMS{KMS: localKMS(t, 1)}
	e := newTestEnvelope(t, kms, store, clock.NewFake(testStart))

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		_, _, err := e.Encrypt(ctx, aadFor("t1", "r"), []byte("x"))
		done <- err
	}()
	<-store.started
	cancel()
	require.ErrorIs(t, <-done, context.Canceled, "调用方取消后立即返回")

	close(store.release)
	_, v, err := e.Encrypt(t.Context(), aadFor("t1", "r"), []byte("x"))
	require.NoError(t, err)
	assert.Equal(t, uint32(1), v)
	assert.Equal(t, int32(1), kms.unwrap.Load(), "只加载一次")
}

// 回归：读取当前 DEK 的加载与 RotateDEK 交错时，不得把当前版本缓存覆盖回旧版本。
func TestEnvelopeCurrentDoesNotOverrideNewerRotation(t *testing.T) {
	t.Parallel()
	store := newGatedStore(seeded1(t))
	e := newTestEnvelope(t, localKMS(t, 1), store, clock.NewFake(testStart))

	type result struct {
		v   uint32
		err error
	}
	done := make(chan result, 1)
	go func() {
		_, v, err := e.Encrypt(t.Context(), aadFor("t1", "r"), []byte("x"))
		done <- result{v, err}
	}()
	<-store.started // 加载已读到旧快照（v1）
	v, err := e.RotateDEK(t.Context(), "t1")
	require.NoError(t, err)
	require.Equal(t, uint32(2), v)
	close(store.release)

	r := <-done
	require.NoError(t, r.err)
	assert.Equal(t, uint32(2), r.v, "较旧的加载结果不覆盖轮换后的当前版本")
	_, v, err = e.Encrypt(t.Context(), aadFor("t1", "r2"), []byte("y"))
	require.NoError(t, err)
	assert.Equal(t, uint32(2), v)
}

func TestAEADCachePutIfNotOlder(t *testing.T) {
	t.Parallel()
	clk := clock.NewFake(testStart)
	c := newAEADCache(clk, 4, time.Minute)
	a1, err := newAEAD(testKey(1))
	require.NoError(t, err)
	a2, err := newAEAD(testKey(2))
	require.NoError(t, err)
	k := dekKey{"t1", currentVersion}

	_, v := c.putIfNotOlder(k, a2, 2)
	assert.Equal(t, uint32(2), v, "不存在时写入")
	got, v := c.putIfNotOlder(k, a1, 1)
	assert.Equal(t, uint32(2), v, "旧版本不覆盖")
	assert.Same(t, a2, got)
	_, v = c.putIfNotOlder(k, a2, 2)
	assert.Equal(t, uint32(2), v, "同版本刷新")
	clk.Advance(time.Minute)
	_, v = c.putIfNotOlder(k, a1, 1)
	assert.Equal(t, uint32(1), v, "过期条目可被覆盖")
}

// 回归：调用方查缓存未命中后、进入 singleflight 之前，另一次加载已完成并写入缓存——合并的加载函数复查缓存，不重复解包。
func TestEnvelopeLoadRechecksCacheAfterMiss(t *testing.T) {
	t.Parallel()
	kms := &countingKMS{KMS: localKMS(t, 1)}
	store := seeded1(t)
	e := newTestEnvelope(t, kms, store, clock.NewFake(testStart))
	ctx := t.Context()
	cipher, _, err := func() ([]byte, uint32, error) {
		e.afterCacheMiss = func() {
			e.afterCacheMiss = nil
			// 在外层调用进入 singleflight 之前完成一次完整加载（模拟交错）。
			_, _, err := e.current(ctx, "t1", true)
			require.NoError(t, err)
			_, err = e.version(ctx, "t1", 1)
			require.NoError(t, err)
		}
		return e.Encrypt(ctx, aadFor("t1", "r"), []byte("x"))
	}()
	require.NoError(t, err)
	assert.Equal(t, int32(1), kms.unwrap.Load(), "复查命中缓存，只解包一次")

	fresh := newTestEnvelope(t, kms, store, clock.NewFake(testStart))
	fresh.afterCacheMiss = func() {
		fresh.afterCacheMiss = nil
		_, err := fresh.version(ctx, "t1", 1)
		require.NoError(t, err)
	}
	plain, err := fresh.Decrypt(ctx, aadFor("t1", "r"), cipher)
	require.NoError(t, err)
	assert.Equal(t, "x", string(plain))
	assert.Equal(t, int32(2), kms.unwrap.Load(), "新实例只解包一次")
}
