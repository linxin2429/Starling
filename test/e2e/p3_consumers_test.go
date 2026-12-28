//go:build e2e

package e2e

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/test/internal/p3check"
)

// TestP3ConsumerInventory 验证 Compose 全部登记和各分区实际兴趣。不能从服务端反推期望清单。
func TestP3ConsumerInventory(t *testing.T) {
	bus := dataBus(t)
	plan := p3check.Consumers(8, []string{"p0", "p1"}, []string{"default"})
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		ctx, cancel := context.WithTimeout(t.Context(), probeTimeout)
		defer cancel()
		assert.NoError(check, p3check.VerifyConsumers(ctx, bus.JetStream(), plan))
	}, 30*time.Second, iamPollInterval)
}
