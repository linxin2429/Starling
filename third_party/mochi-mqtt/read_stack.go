// SPDX-License-Identifier: MIT

package mqtt

import (
	"runtime"
	"sync"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"
)

type readPool struct {
	once sync.Once
	wg   sync.WaitGroup
	jobs chan *readJob
	free sync.Pool
}

type readJobInput struct {
	fn       func(*readJob) (bool, error)
	server   *Server
	client   *Client
	header   packets.FixedHeader
	deadline time.Time
	listener string
	counted  *bool
}

type readJob struct {
	readJobInput
	wg       sync.WaitGroup
	handled  bool
	returned bool
	err      error
	panicked any
}

func readHandshake(j *readJob) (bool, error) {
	return false, j.server.handshake(j.client, j.listener, j.counted)
}

func readFrame(j *readJob) (bool, error) {
	return j.client.readOne(&j.header, j.server, nil, j.deadline)
}

// Serve 启动，Close 关闭 done 并等待。已接手的任务必须执行完才可退出。
func (p *readPool) start(done <-chan bool, count int) {
	p.once.Do(func() {
		p.wg.Add(count)
		for i := 0; i < count; i++ {
			go p.worker(done)
		}
	})
}

func (p *readPool) worker(done <-chan bool) {
	defer p.wg.Done()
	for {
		select {
		case <-done:
			return
		default:
		}
		select {
		case job := <-p.jobs:
			job.execute()
		case <-done:
			return
		}
	}
}

func (p *readPool) wait() {
	p.once.Do(func() {}) // 允许未启动即关闭，禁止在 Wait 之后再添加工作协程。
	p.wg.Wait()
}

func (r *readJob) execute() {
	defer r.wg.Done()
	defer func() { r.panicked = recover() }()
	r.handled, r.err = r.fn(r)
	r.returned = true
}

// 无缓冲交接，所有工作协程都忙时原地执行。读循环始终等本次处理结束，
// 关闭连接也不能提前返回，否则清理或下一帧会与当前帧的钩子、额度释放并发。
func (p *readPool) run(job readJobInput) (bool, error) {
	r, _ := p.free.Get().(*readJob)
	if r == nil {
		r = new(readJob)
	}
	r.readJobInput = job
	r.wg.Add(1)
	select {
	case p.jobs <- r:
	default:
		r.execute()
	}
	r.wg.Wait()
	handled, err, panicked, returned := r.handled, r.err, r.panicked, r.returned
	*r = readJob{} // 归还前断开对上一连接和报错的引用。
	p.free.Put(r)
	if panicked != nil {
		panic(panicked)
	}
	if !returned {
		runtime.Goexit()
	}
	return handled, err
}
