package aip_test

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"github.com/linxin2429/Starling/pkg/aip"
)

// demo 是编码注册表测试用的领域类型。
type demo struct{ v string }

func TestCodec(t *testing.T) {
	t.Parallel()
	c := aip.NewCodec("审计值")
	aip.Register(c, func(d *demo) (proto.Message, error) { return wrapperspb.String(d.v), nil })
	aip.Register(c, func(d demo) (proto.Message, error) {
		if d.v == "" {
			return nil, errors.New("空值")
		}
		return nil, nil //nolint:nilnil // 测试编码函数返回空消息
	})

	m, err := c.Encode(&demo{v: "x"})
	require.NoError(t, err)
	assert.Equal(t, "x", m.(*wrapperspb.StringValue).GetValue())

	direct := wrapperspb.Int64(1)
	m, err = c.Encode(direct)
	require.NoError(t, err)
	assert.Same(t, direct, m, "proto 消息原样返回")

	_, err = c.Encode(42)
	require.ErrorContains(t, err, "审计值类型 int 未注册编码")
	_, err = c.Encode(demo{})
	require.ErrorContains(t, err, "空值")
	_, err = c.Encode(demo{v: "y"})
	require.ErrorContains(t, err, "审计值 aip_test.demo: 编码结果为空")

	// 重复注册时后者覆盖前者
	aip.Register(c, func(*demo) (proto.Message, error) { return wrapperspb.String("override"), nil })
	m, err = c.Encode(&demo{v: "x"})
	require.NoError(t, err)
	assert.Equal(t, "override", m.(*wrapperspb.StringValue).GetValue())
}
