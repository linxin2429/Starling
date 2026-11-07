package buildinfo_test

import (
	"runtime"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/dengxinlin/iot-platform/pkg/buildinfo"
)

func TestGet(t *testing.T) {
	t.Parallel()
	info := buildinfo.Get()
	assert.Equal(t, buildinfo.Version, info.Version)
	assert.Equal(t, buildinfo.Commit, info.Commit)
	assert.Equal(t, buildinfo.BuildTime, info.BuildTime)
	assert.Equal(t, runtime.Version(), info.GoVersion)
}
