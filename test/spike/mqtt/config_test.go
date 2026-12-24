package mqttspike

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConfigDefaultsAndValidate(t *testing.T) {
	t.Parallel()
	def := Config{Node: "node-a"}.withDefaults()
	assert.Equal(t, DefaultAddr, def.Addr)
	assert.Equal(t, CommitSync, def.Commit)
	assert.Equal(t, FailNack, def.Failure)
	assert.Equal(t, MsgIDMid, def.MsgID)
	assert.Equal(t, DefaultMaxPending, def.MaxPending)
	assert.Equal(t, DefaultReconcileInterval, def.ReconcileInterval)
	require.NoError(t, def.validate())

	tests := []struct {
		name string
		cfg  Config
		ok   bool
	}{
		{name: "缺省", cfg: Config{Node: "a"}, ok: true},
		{name: "全部取值", cfg: Config{
			Node: "a_1", Commit: CommitPipelined, Failure: FailWithhold, MsgID: MsgIDContent,
			ReceiveMaximum: 8, MaxPending: 8, ReconcileInterval: -1,
		}, ok: true},
		{name: "节点 ID 含大写", cfg: Config{Node: "Node"}},
		{name: "节点 ID 为空", cfg: Config{}},
		{name: "提交方式未知", cfg: Config{Node: "a", Commit: "x"}},
		{name: "失败策略未知", cfg: Config{Node: "a", Failure: "x"}},
		{name: "消息 ID 方式未知", cfg: Config{Node: "a", MsgID: "x"}},
		{name: "分区数越界", cfg: Config{Node: "a", Partitions: 2000}},
		{name: "超时为负", cfg: Config{Node: "a", CommitTimeout: -time.Second}},
		{name: "在途上限超过 Receive Maximum", cfg: Config{Node: "a", ReceiveMaximum: 4, MaxPending: 5}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.cfg.withDefaults().validate()
			if tt.ok {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, ErrInvalidConfig)
		})
	}
}

func TestNewNodeRequiresDeps(t *testing.T) {
	t.Parallel()
	_, err := NewNode(Config{Node: "a"}, Deps{})
	require.ErrorIs(t, err, ErrInvalidConfig)
	_, err = NewNode(Config{Node: "BAD"}, Deps{})
	require.ErrorIs(t, err, ErrInvalidConfig)
}

func TestParseIdentity(t *testing.T) {
	t.Parallel()
	tests := []struct {
		in string
		ok bool
	}{
		{in: "a1B2.dev-01", ok: true},
		{in: "pk.dn@x:y_z", ok: true},
		{in: "pk"},
		{in: ".dn"},
		{in: "pk."},
		{in: "p-k.dn"},
		{in: "pk.d n"},
	}
	for _, tt := range tests {
		t.Run(tt.in, func(t *testing.T) {
			id, ok := ParseIdentity(tt.in)
			require.Equal(t, tt.ok, ok)
			if !ok {
				return
			}
			assert.Equal(t, tt.in, id.ClientID)
			assert.NotEqual(t, uuid.Nil, id.DeviceID)
			again, _ := ParseIdentity(tt.in)
			assert.Equal(t, id, again, "派生的 ID 必须确定")
		})
	}

	id, _ := ParseIdentity("pk.dn")
	other, _ := ParseIdentity("pk.dn2")
	assert.Equal(t, id.TenantID, other.TenantID)
	assert.Equal(t, id.ProductID, other.ProductID)
	assert.NotEqual(t, id.DeviceID, other.DeviceID)
	assert.True(t, id.Allowed("/sys/pk/dn/thing/property/post"))
	assert.True(t, id.Allowed("/sys/pk/dn/#"))
	assert.False(t, id.Allowed("/sys/pk/dn/"))
	assert.False(t, id.Allowed("/sys/pk/dn2/thing/property/post"))
	assert.False(t, id.Allowed("$SYS/x"))
}

func TestContentMsgID(t *testing.T) {
	t.Parallel()
	a := ContentMsgID("d", "/t", []byte("p"))
	assert.Len(t, a, 64)
	assert.Equal(t, a, ContentMsgID("d", "/t", []byte("p")))
	assert.NotEqual(t, a, ContentMsgID("d", "/t", []byte("q")))
	assert.NotEqual(t, ContentMsgID("d", "/tp", nil), ContentMsgID("d", "/t", []byte("p")), "字段之间有分隔符")
}

// TestNodeDisablesSysTopics 验证接入节点启动后无系统主题的保留消息。
func TestNodeDisablesSysTopics(t *testing.T) {
	t.Parallel()
	n := newUnitEnv(t).startNode(t, Config{Node: "a"}, "", nil)
	require.True(t, n.srv.Options.DisableSysTopics)
	assert.Empty(t, n.srv.Topics.Messages("$SYS/broker/version"))
	assert.Zero(t, n.srv.Topics.Retained.Len())
}
