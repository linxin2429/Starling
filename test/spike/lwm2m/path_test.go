package lwm2m

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dengxinlin/iot-platform/pkg/errorx"
)

func TestParsePath(t *testing.T) {
	tests := []struct {
		in      string
		want    string
		depth   int
		wantErr bool
	}{
		{in: "", want: "/", depth: 0},
		{in: "/", want: "/", depth: 0},
		{in: "/3", want: "/3", depth: 1},
		{in: "/3/0", want: "/3/0", depth: 2},
		{in: "/3/0/1/", want: "/3/0/1", depth: 3},
		{in: " /3442/0/1110/0 ", want: "/3442/0/1110/0", depth: 4},
		{in: "/65534/65534", want: "/65534/65534", depth: 2},
		{in: "3/0", wantErr: true},
		{in: "/3/x", wantErr: true},
		{in: "/3//1", wantErr: true},
		{in: "/65535", wantErr: true},
		{in: "/-1", wantErr: true},
		{in: "/1/2/3/4/5", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.in, func(t *testing.T) {
			p, err := ParsePath(tt.in)
			if tt.wantErr {
				require.Error(t, err)
				assert.True(t, errorx.IsReason(err, ReasonInvalidPath))
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, p.String())
			assert.Equal(t, tt.depth, p.Depth())
		})
	}
}

func TestPathNavigation(t *testing.T) {
	p := MustPath(3, 0, 6, 1)
	assert.Equal(t, uint16(3), p.ObjectID())
	assert.Equal(t, uint16(0), p.InstanceID())
	assert.Equal(t, uint16(6), p.ResourceID())
	assert.Equal(t, uint16(1), p.ResourceInstanceID())
	assert.Equal(t, MustPath(3, 0, 6), p.Parent())
	assert.Equal(t, MustPath(), MustPath().Parent())
	assert.Equal(t, MustPath(3), MustPath(3, 0).Parent())

	c, err := MustPath(3, 0).Child(14)
	require.NoError(t, err)
	assert.Equal(t, MustPath(3, 0, 14), c)
	_, err = p.Child(1)
	require.Error(t, err)
	_, err = MustPath(3).Child(65535)
	require.Error(t, err)

	tests := []struct {
		p, prefix Path
		want      bool
	}{
		{MustPath(3, 0, 1), MustPath(3, 0), true},
		{MustPath(3, 0, 1), MustPath(3, 0, 1), true},
		{MustPath(3, 0, 1), MustPath(), true},
		{MustPath(3, 0), MustPath(3, 0, 1), false},
		{MustPath(3, 1, 1), MustPath(3, 0), false},
	}
	for _, tt := range tests {
		assert.Equal(t, tt.want, tt.p.HasPrefix(tt.prefix), "%s 前缀 %s", tt.p, tt.prefix)
	}
}

func TestNewPathErrors(t *testing.T) {
	_, err := NewPath(1, 2, 3, 4, 5)
	require.Error(t, err)
	_, err = NewPath(70000)
	require.Error(t, err)
	assert.Panics(t, func() { MustPath(-1) })
}
