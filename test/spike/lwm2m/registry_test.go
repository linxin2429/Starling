package lwm2m

import (
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/clock"
	"github.com/dengxinlin/iot-platform/pkg/errorx"
)

var t0 = time.Date(2026, 11, 8, 0, 0, 0, 0, time.UTC)

func newTestRegistry(grace time.Duration) (*Registry, *clock.Fake) {
	clk := clock.NewFake(t0)
	r := NewRegistry(clk, grace)
	n := 0
	r.newID = func() string { n++; return "reg-" + strconv.Itoa(n) }
	return r, clk
}

func TestRegistryLifecycle(t *testing.T) {
	r, clk := newTestRegistry(2 * time.Second)
	reg, replaced, err := r.Register(Registration{
		Endpoint: "dev-1", Lifetime: 60 * time.Second, Version: "1.1", Binding: "U",
		Objects: []Path{MustPath(3, 0)}, ObjectVersions: map[uint16]string{3: "1.2"},
	})
	require.NoError(t, err)
	assert.Nil(t, replaced)
	assert.Equal(t, "reg-1", reg.ID)
	assert.Equal(t, t0, reg.RegisteredAt)
	assert.Equal(t, t0.Add(time.Minute), reg.ExpiresAt())
	assert.True(t, reg.HasObject(MustPath(3, 0)))
	assert.False(t, reg.Secure())

	// 返回的是副本，修改不影响注册表。
	reg.Objects[0] = MustPath(9)
	got, ok := r.Get("reg-1")
	require.True(t, ok)
	assert.Equal(t, MustPath(3, 0), got.Objects[0])

	clk.Advance(30 * time.Second)
	lt, b, sms := 120*time.Second, "UQ", "+8613800000000"
	upd, err := r.Update("reg-1", UpdateParams{
		Lifetime: &lt, Binding: &b, SMSNumber: &sms, Objects: []Path{MustPath(3, 0), MustPath(5, 0)},
		ObjectVersions: map[uint16]string{}, Addr: "10.0.0.2:5683",
	})
	require.NoError(t, err)
	assert.Equal(t, lt, upd.Lifetime)
	assert.Equal(t, "UQ", upd.Binding)
	assert.Equal(t, sms, upd.SMSNumber)
	assert.Len(t, upd.Objects, 2)
	assert.Equal(t, "10.0.0.2:5683", upd.Addr)
	assert.Equal(t, t0.Add(30*time.Second), upd.UpdatedAt)

	// 空更新只刷新 lifetime 起点。
	clk.Advance(10 * time.Second)
	upd, err = r.Update("reg-1", UpdateParams{})
	require.NoError(t, err)
	assert.Len(t, upd.Objects, 2)
	assert.Equal(t, t0.Add(40*time.Second), upd.UpdatedAt)

	byEP, ok := r.ByEndpoint("dev-1")
	require.True(t, ok)
	assert.Equal(t, "reg-1", byEP.ID)

	dereg, err := r.Deregister("reg-1")
	require.NoError(t, err)
	assert.Equal(t, "dev-1", dereg.Endpoint)
	_, ok = r.ByEndpoint("dev-1")
	assert.False(t, ok)
	_, ok = r.Get("reg-1")
	assert.False(t, ok)
}

func TestRegistryReplaceSameEndpoint(t *testing.T) {
	r, _ := newTestRegistry(0)
	first, _, err := r.Register(Registration{Endpoint: "dev", Lifetime: time.Minute})
	require.NoError(t, err)
	second, replaced, err := r.Register(Registration{Endpoint: "dev", Lifetime: time.Minute})
	require.NoError(t, err)
	require.NotNil(t, replaced)
	assert.Equal(t, first.ID, replaced.ID)
	assert.NotEqual(t, first.ID, second.ID)
	_, ok := r.Get(first.ID)
	assert.False(t, ok)
	assert.Len(t, r.List(), 1)
}

func TestRegistrySweep(t *testing.T) {
	r, clk := newTestRegistry(2 * time.Second)
	_, _, err := r.Register(Registration{Endpoint: "b", Lifetime: 10 * time.Second})
	require.NoError(t, err)
	_, _, err = r.Register(Registration{Endpoint: "a", Lifetime: 10 * time.Second})
	require.NoError(t, err)
	_, _, err = r.Register(Registration{Endpoint: "long", Lifetime: time.Hour})
	require.NoError(t, err)

	clk.Advance(12 * time.Second) // 恰好到 lifetime + 宽限期，尚未过期
	assert.Empty(t, r.Sweep())

	clk.Advance(time.Millisecond)
	expired := r.Sweep()
	require.Len(t, expired, 2)
	assert.Equal(t, "a", expired[0].Endpoint)
	assert.Equal(t, "b", expired[1].Endpoint)
	list := r.List()
	require.Len(t, list, 1)
	assert.Equal(t, "long", list[0].Endpoint)
}

func TestRegistryErrors(t *testing.T) {
	r, _ := newTestRegistry(0)
	_, _, err := r.Register(Registration{Lifetime: time.Minute})
	assert.True(t, errorx.IsReason(err, ReasonInvalidRegistration))
	_, _, err = r.Register(Registration{Endpoint: "x"})
	assert.True(t, errorx.IsReason(err, ReasonInvalidRegistration))
	_, err = r.Update("nope", UpdateParams{})
	assert.True(t, errorx.IsCode(err, errorx.CodeNotFound))
	_, err = r.Deregister("nope")
	assert.True(t, errorx.IsCode(err, errorx.CodeNotFound))

	reg, _, err := r.Register(Registration{Endpoint: "x", Lifetime: time.Minute})
	require.NoError(t, err)
	zero := time.Duration(0)
	_, err = r.Update(reg.ID, UpdateParams{Lifetime: &zero})
	assert.True(t, errorx.IsReason(err, ReasonInvalidRegistration))
}

func TestRegistryDefaultID(t *testing.T) {
	r := NewRegistry(clock.NewFake(t0), 0)
	reg, _, err := r.Register(Registration{Endpoint: "x", Lifetime: time.Minute})
	require.NoError(t, err)
	assert.Len(t, reg.ID, 32, "缺省注册标识为 32 位十六进制 UUIDv7")
}

func TestMemoryPSKStore(t *testing.T) {
	s := NewMemoryPSKStore()
	key := []byte{1, 2, 3}
	require.NoError(t, s.Add(PSKCredential{Identity: "id-1", Key: key, Endpoint: "ep-1"}))
	key[0] = 9
	c, ok := s.LookupIdentity("id-1")
	require.True(t, ok)
	assert.Equal(t, []byte{1, 2, 3}, c.Key, "应保存密钥副本")
	assert.Equal(t, "ep-1", c.Endpoint)
	assert.True(t, s.EndpointHasPSK("ep-1"))
	assert.False(t, s.EndpointHasPSK("ep-2"))
	_, ok = s.LookupIdentity("id-2")
	assert.False(t, ok)

	// 同一身份与 endpoint 重复添加（换密钥）允许。
	require.NoError(t, s.Add(PSKCredential{Identity: "id-1", Key: []byte{4}, Endpoint: "ep-1"}))
	tests := []PSKCredential{
		{Identity: "", Key: key, Endpoint: "ep"},
		{Identity: "id", Key: nil, Endpoint: "ep"},
		{Identity: "id", Key: key, Endpoint: ""},
		{Identity: "id-1", Key: key, Endpoint: "ep-other"},
		{Identity: "id-other", Key: key, Endpoint: "ep-1"},
	}
	for _, c := range tests {
		require.Error(t, s.Add(c), "%+v", c)
	}
}
