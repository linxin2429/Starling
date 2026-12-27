//go:build integration

package nodecontrol

import (
	"testing"

	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

func TestNodeControlNATS(t *testing.T) {
	url := mqtest.StartNATS(t)
	t.Run("跨节点控制", func(t *testing.T) { exerciseControl(t, url) })
	t.Run("领域事件与死信补偿", func(t *testing.T) { exerciseDomain(t, url) })
}
