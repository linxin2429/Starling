package data

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/linxin2429/Starling/services/product/internal/biz"
)

// topicClassCalls 返回 Topic 类仓储全部方法的调用。
func topicClassCalls(ctx context.Context, r *TopicClassRepo) map[string]func() error {
	id := uuid.New()
	c := &biz.TopicClass{ID: id, TenantID: id, ProductID: id, Path: "a", Access: biz.TopicAccessPub, Revision: 1}
	return map[string]func() error{
		"GetTopicClass":     func() error { _, err := r.GetTopicClass(ctx, id, id, id); return err },
		"ListTopicClasses":  func() error { _, err := r.ListTopicClasses(ctx, id, id); return err },
		"CountTopicClasses": func() error { _, err := r.CountTopicClasses(ctx, id, id); return err },
		"InsertTopicClass":  func() error { _, err := r.InsertTopicClass(ctx, c); return err },
		"UpdateTopicClass":  func() error { _, err := r.UpdateTopicClass(ctx, c); return err },
		"DeleteTopicClass":  func() error { return r.DeleteTopicClass(ctx, id, id, id) },
		"TouchProduct":      func() error { _, err := r.TouchProduct(ctx, id, id); return err },
	}
}

// TestTopicClassRepoRequireTx 覆盖仓储在事务外被调用（编程错误）时返回 errNotInTx。
func TestTopicClassRepoRequireTx(t *testing.T) {
	t.Parallel()
	d, _ := newFakeData(t)
	for name, call := range topicClassCalls(context.Background(), NewTopicClassRepo(d)) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			require.ErrorIs(t, call(), errNotInTx)
		})
	}
}

// TestTopicClassRepoDBError 覆盖驱动错误原样包装返回（不翻译为不存在或冲突）。
func TestTopicClassRepoDBError(t *testing.T) {
	t.Parallel()
	boom := errors.New("boom")
	for name := range topicClassCalls(context.Background(), nil) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			d, fake := newFakeData(t)
			fake.On(`product`).Fail(boom)
			err := NewTransactor(d).InTx(context.Background(), testTenant, func(ctx context.Context) error {
				return topicClassCalls(ctx, NewTopicClassRepo(d))[name]()
			})
			require.ErrorIs(t, err, boom)
		})
	}
}
