package fleet

import (
	"context"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
)

// 同一设备始终由同一个工作协程提交。队列只放时间片和下标，实际报文到提交时生成。
// 即使 SDK 或运行时出现长暂停，也只有固定数量的工作协程和待提交任务。
const (
	maxSubmitters = 128
	postCapacity  = 64
	resetCapacity = 32768
)

type submission struct {
	index, phase int
	ms           int64
}

type queues struct {
	active sync.WaitGroup
	posts  []chan submission
	resets chan action
}

func reportParents(ctx context.Context, devices int) ([]context.Context, context.CancelFunc) {
	parents := make([]context.Context, min(maxSubmitters, devices))
	cancel := make([]context.CancelFunc, len(parents))
	for i := range parents {
		parents[i], cancel[i] = context.WithCancel(ctx)
	}
	return parents, func() {
		for _, stop := range cancel {
			stop()
		}
	}
}

func (r *Runner) newQueues(ctx context.Context, workers *errgroup.Group, reports []context.Context) *queues {
	q := &queues{posts: make([]chan submission, min(maxSubmitters, len(reports)))}
	// 所有工作协程与设备共用 errgroup。任一协程失败，已经提交的消息也会收到取消。
	// 另以 active 等待本轮排队任务收尾，正常运行时先完成调度，再关闭 SDK。
	start := func(work func() error) {
		q.active.Add(1)
		workers.Go(func() error {
			defer q.active.Done()
			return work()
		})
	}
	for i := range q.posts {
		jobs := make(chan submission, postCapacity)
		q.posts[i] = jobs
		start(func() error { return r.submit(ctx, reports, jobs) })
	}
	if len(r.actions) > 0 {
		q.resets = make(chan action, min(resetCapacity, len(r.actions)))
		start(func() error {
			for a := range q.resets {
				if err := ctx.Err(); err != nil {
					return err
				}
				if err := a.slot.breakConnection(a.instruction); err != nil {
					return err
				}
			}
			return nil
		})
	}
	return q
}

func (r *Runner) submit(ctx context.Context, reports []context.Context, jobs <-chan submission) error {
	origin := r.Manifest.Phases[0].StartMS
	for j := range jobs {
		if err := ctx.Err(); err != nil {
			return err
		}
		offset := time.Duration(j.ms-origin) * time.Millisecond
		//nolint:contextcheck // 每台设备的上报上下文由分片生命周期派生，须跨越多次重新建连。
		if r.send(reports[j.index], &r.slots[j.index], j.phase, offset, time.UnixMilli(j.ms)) {
			r.Stats.Scheduled(j.phase, j.ms, 0, 1, 0, 0)
		}
	}
	return nil
}

func (q *queues) finish() {
	for _, jobs := range q.posts {
		close(jobs)
	}
	if q.resets != nil {
		close(q.resets)
	}
	q.active.Wait()
}
