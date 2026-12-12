package biz_test

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/linxin2429/Starling/services/device/internal/biz"
	"github.com/linxin2429/Starling/services/device/internal/biz/mock"
)

func TestCountProductDevices(t *testing.T) {
	t.Parallel()
	counter := mock.NewMockProductDeviceCounter(gomock.NewController(t))
	var calls []string
	uc := biz.NewInternalCountUsecase(biz.InternalCountDeps{
		Tx: directTx{mu: new(sync.Mutex), calls: &calls}, Counter: counter,
	})
	counter.EXPECT().CountProductDevices(gomock.Any(), testTenant, testProduct).Return(int64(7), nil)
	n, err := uc.CountProductDevices(context.Background(), testTenant, testProduct)
	require.NoError(t, err)
	assert.Equal(t, int64(7), n)
	assert.Equal(t, []string{"ro"}, calls, "只读事务")
	counter.EXPECT().CountProductDevices(gomock.Any(), testTenant, testProduct).Return(int64(0), errBoom)
	_, err = uc.CountProductDevices(context.Background(), testTenant, testProduct)
	require.ErrorIs(t, err, errBoom)
}
