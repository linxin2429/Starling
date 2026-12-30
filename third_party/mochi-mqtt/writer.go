// SPDX-License-Identifier: MIT

package mqtt

import (
	"bytes"
	"sync/atomic"
	"time"

	"github.com/mochi-mqtt/server/v2/packets"
)

type writeEnd struct {
	cause      error
	disconnect bool
}

// writeQueueFull 和 enqueue 均由持有 publishMu 的投递者调用。
func (cl *Client) writeQueueFull() bool {
	if cl.State.outbound != nil {
		return len(cl.State.outbound) == cap(cl.State.outbound)
	}
	return len(cl.State.pending) >= int(cl.ops.options.Capabilities.MaximumClientWritesPending)
}

func (cl *Client) enqueue(pk *packets.Packet) bool {
	st := &cl.State
	if st.outbound != nil {
		select {
		case st.outbound <- pk:
			atomic.AddInt32(&st.outboundQty, 1)
			return true
		default:
			return false
		}
	}
	if cl.writeQueueFull() {
		return false
	}
	atomic.AddInt32(&st.outboundQty, 1)
	if st.writing {
		st.pending = append(st.pending, pk)
	} else {
		// 第一条报文直接交给写者，单次应答无需分配队列。
		st.writing = true
		st.writers.Add(1)
		go cl.writePending(pk)
	}
	return true
}

func (cl *Client) writePending(pk *packets.Packet) {
	st := &cl.State
	defer st.writers.Done()
	for {
		if err := cl.WritePacket(*pk); err != nil {
			// 编码也可能在接收投递后失败，此时同样要向读循环保留原因。
			cl.StopWriteFailure(err)
		}
		releaseQueued(pk)
		atomic.AddInt32(&st.outboundQty, -1)

		// 取下一条和空队列交接与入队互斥，避免刚入队时最后一个写者退出。
		st.publishMu.Lock()
		if len(st.pending) == 0 {
			st.writing = false
			st.publishMu.Unlock()
			return
		}
		pk = st.pending[0]
		st.pending[0] = nil
		st.pending = st.pending[1:]
		if len(st.pending) == 0 {
			st.pending = nil
		}
		st.publishMu.Unlock()
	}
}

// StopWriteFailure 在写流程失败时中止连接，使读循环按异常断开处理遗嘱。
// 成功写出 CONNACK 后，由会话钩子解除握手写期限，失败时调用此方法。
func (cl *Client) StopWriteFailure(err error) {
	if err != nil {
		cl.failWrite(err)
	}
	cl.Stop(err)
}

func (cl *Client) failWrite(err error) {
	if !cl.Closed() {
		cl.State.writeEnd.CompareAndSwap(nil, &writeEnd{cause: err})
	}
}

// 后到的报文可能先调用 Stop(ErrConnectionClosed)，须在放开写锁前保留断开原因。
func (cl *Client) finishDisconnect(pk *packets.Packet) {
	code := packets.Code{Code: pk.ReasonCode, Reason: pk.Properties.ReasonString}
	if code == (packets.Code{}) {
		code = packets.CodeDisconnect
	}
	cl.State.writeEnd.CompareAndSwap(nil, &writeEnd{cause: code, disconnect: true})
}

func (cl *Client) discardPending() {
	st := &cl.State
	// cancelOpen 后仍可能有已通过检查的投递者，在同一把锁下接收最后一次入队。
	st.publishMu.Lock()
	pending := st.pending
	st.pending = nil
	st.publishMu.Unlock()

	// 当前正在写的报文由写者在网络写返回后释放。
	for _, pk := range pending {
		releaseQueued(pk)
	}
	atomic.AddInt32(&st.outboundQty, -int32(len(pending)))
	cl.releaseOwnedInflight()
}

// 调用者持有写锁，头和正文共用一次写期限，任意一段短写都终止连接。
func (cl *Client) writeTimed(buf *bytes.Buffer, payload []byte, timeout time.Duration, keepDeadline bool) (int64, error) {
	conn := cl.Net.Conn
	if err := conn.SetWriteDeadline(time.Now().Add(timeout)); err != nil {
		return 0, err
	}
	n, err := buf.WriteTo(conn)
	if err != nil {
		return n, err
	}
	if len(payload) > 0 {
		m, err := bytes.NewReader(payload).WriteTo(conn)
		n += m
		if err != nil {
			return n, err
		}
	}
	// 成功 CONNACK 由接入层解除握手写期限，DISCONNECT 后不再写入。
	if keepDeadline {
		return n, nil
	}
	return n, conn.SetWriteDeadline(time.Time{})
}
