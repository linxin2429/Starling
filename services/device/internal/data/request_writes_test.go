package data

import (
	"context"
	"testing"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestRequestWriteRetries(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	for _, op := range []string{"set", "eval", "evalsha", "hgetall"} {
		t.Run(op, func(t *testing.T) {
			c := redis.NewClient(&redis.Options{})
			t.Cleanup(func() { require.NoError(t, c.Close()) })
			ProtectRequestWrites(c)
			check := &inspectRequestWrite{}
			c.AddHook(check)
			require.NoError(t, c.Process(ctx, redis.NewCmd(ctx, op, "key")))
			require.Equal(t, op != "hgetall", check.noRetry)
		})
	}
}

type inspectRequestWrite struct {
	requestWriteHook
	noRetry bool
}

func (h *inspectRequestWrite) ProcessHook(redis.ProcessHook) redis.ProcessHook {
	return func(_ context.Context, cmd redis.Cmder) error {
		h.noRetry = cmd.NoRetry()
		return nil
	}
}
