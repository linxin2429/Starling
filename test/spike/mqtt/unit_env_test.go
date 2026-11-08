package mqttspike

import (
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/dengxinlin/iot-platform/pkg/testutil/mqtest"
)

// newUnitEnv 使用进程内 NATS（JetStream）与 miniredis，不依赖 Docker，随 make test 运行。
func newUnitEnv(t *testing.T) *env {
	t.Helper()
	url := mqtest.RunServer(t)
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	return newEnv(t, url, rdb)
}
