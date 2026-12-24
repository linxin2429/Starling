package pushclient

import (
	"context"
	"slices"

	pushv1 "github.com/linxin2429/Starling/api/gen/go/iot/push/v1"
)

type baselineJob struct {
	sub   *pushv1.Subscription
	types []pushv1.UpdateType
}

type baselineResult struct {
	frames []*pushv1.ServerFrame
	err    error
}

func union(a, b []pushv1.UpdateType) []pushv1.UpdateType {
	for _, t := range b {
		if !slices.Contains(a, t) {
			a = append(a, t)
		}
	}
	return a
}

// 每个订阅最多有一条待处理的回读请求，当前请求未返回时合并后续触发。
func (a *attempt) enqueue(id string, filter []pushv1.UpdateType) {
	if a.Baseline == nil {
		return
	}
	ack := a.acknowledged[id]
	sub := a.subscriptions[id]
	job := a.queued[id]
	for _, t := range sub.GetTypes() {
		if slices.Contains(ack.GetDeniedTypes(), t) || len(filter) > 0 && !slices.Contains(filter, t) {
			continue
		}
		if !slices.Contains(job.types, t) {
			job.types = append(job.types, t)
		}
	}
	if len(job.types) > 0 {
		job.sub = sub
		a.queued[id] = job
	}
}

func (a *attempt) nextJob() (chan<- baselineJob, baselineJob) {
	for _, job := range a.queued {
		return a.jobs, job
	}
	return nil, baselineJob{}
}

func (a *attempt) readBaselines(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case job := <-a.jobs:
			frames, err := a.Baseline(ctx, job.sub, job.types)
			select {
			case <-ctx.Done():
				return
			case a.done <- baselineResult{frames, err}:
			}
		}
	}
}
