//go:build integration

package natsinit_test

import (
	"testing"

	"github.com/linxin2429/Starling/pkg/testutil/mqtest"
)

// TestIntegrationStreamCapacityMigration 在与部署同版本的 NATS 容器上验证限容迁移和重复执行。
func TestIntegrationStreamCapacityMigration(t *testing.T) {
	testStreamCapacityMigration(t, connectJetStream(t, mqtest.StartNATS(t)))
}
