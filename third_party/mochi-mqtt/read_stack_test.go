//go:build go1.25

// SPDX-License-Identifier: MIT

package mqtt

import (
	"bytes"
	"context"
	"io"
	"net"
	"runtime"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

type blockedRead struct {
	net.Conn
	entered, release chan struct{}
}

func (r *blockedRead) BeforePublish(ctx context.Context, _ int, _ time.Time) error {
	close(r.entered)
	<-ctx.Done()
	<-r.release
	return ctx.Err()
}

func (*blockedRead) AfterPublish() { panic("准入失败不应释放额度") }

func TestReadStackStopAndSaturation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := New(&Options{OnDemandWriteTimeout: time.Second})
		require.NotNil(t, s.reads)
		require.Zero(t, cap(s.reads.jobs))
		s.reads.start(s.done, 1)
		synctest.Wait()
		a, b := net.Pipe()
		defer b.Close()
		guard := &blockedRead{Conn: a, entered: make(chan struct{}), release: make(chan struct{})}
		cl := s.NewClient(guard, "tcp", "first", false)
		defer cl.Stop(nil)
		done := make(chan error, 1)
		go func() { done <- s.readClient(cl) }()
		_, err := b.Write([]byte{0x32, 100})
		require.NoError(t, err)
		<-guard.entered
		cl.Stop(nil)
		synctest.Wait()
		require.Empty(t, done)

		// 另一个连接不能被阻塞，也不能越过名额上限。
		handled, err := s.reads.run(readJobInput{fn: func(*readJob) (bool, error) { return true, io.ErrShortWrite }})
		require.True(t, handled)
		require.ErrorIs(t, err, io.ErrShortWrite)
		stopped := make(chan error, 1)
		go func() { stopped <- s.Close() }()
		synctest.Wait()
		require.Empty(t, stopped)

		close(guard.release)
		require.ErrorIs(t, <-done, context.Canceled)
		require.NoError(t, <-stopped)
		handled, err = s.reads.run(readJobInput{fn: func(*readJob) (bool, error) { return false, io.ErrUnexpectedEOF }})
		require.False(t, handled)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	})
}

func TestReadStackUnwind(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := New(&Options{OnDemandWriteTimeout: time.Second})
		s.reads.start(s.done, 1)
		synctest.Wait()
		require.PanicsWithValue(t, "hook", func() {
			s.reads.run(readJobInput{fn: func(*readJob) (bool, error) { panic("hook") }})
		})
		synctest.Wait()
		exited := make(chan struct{})
		var returned bool
		go func() {
			defer close(exited)
			s.reads.run(readJobInput{fn: func(*readJob) (bool, error) {
				runtime.Goexit()
				return false, nil
			}})
			returned = true
		}()
		<-exited
		require.False(t, returned)
		require.NoError(t, s.Close())
		require.Nil(t, New(nil).reads)
	})
}

func TestReadStackReuse(t *testing.T) {
	s := New(&Options{OnDemandWriteTimeout: time.Second, DisableSysTopics: true})
	require.NoError(t, s.Serve())
	defer func() { require.NoError(t, s.Close()) }()
	for i := 0; i < 100; i++ {
		handled, err := s.reads.run(readJobInput{fn: func(j *readJob) (bool, error) {
			if j.err != nil || j.panicked != nil || j.returned || j.handled {
				return false, io.ErrClosedPipe
			}
			if i%2 == 0 {
				return true, io.EOF
			}
			return false, nil
		}})
		if i%2 == 0 {
			require.True(t, handled)
			require.ErrorIs(t, err, io.EOF)
		} else {
			require.False(t, handled)
			require.NoError(t, err)
		}
	}
}

func BenchmarkReadStackPing(b *testing.B) {
	s := New(&Options{OnDemandWriteTimeout: time.Second, DisableSysTopics: true})
	require.NoError(b, s.Serve())
	defer func() { require.NoError(b, s.Close()) }()
	cl, c := pingClient(b, s)
	frame := []byte{0xc0, 0}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		c.input.Reset(frame)
		c.sent.Reset()
		if err := s.readClient(cl); err != io.EOF || !bytes.Equal(c.sent.Bytes(), []byte{0xd0, 0}) {
			b.Fatal(err)
		}
	}
}
