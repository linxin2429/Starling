package outbox

// isolation 只用于 3.1.1。没有证据表明同一连接上其他报文能成功时，断开绝不视为永久拒绝。
type isolation struct {
	single, confirmed, written bool
	last                       *entry
	consecutive                int
}

func (i *isolation) reset() {
	i.confirmed = false
	i.written = false
	i.last = nil
}

func (i *isolation) ack(e *entry, items []*entry) {
	i.confirmed = true
	i.consecutive = 0
	i.last = nil
	e.failures = 0
	e.suspect = false
	if i.single {
		for _, x := range items {
			if x.suspect {
				return
			}
		}
		i.single = false
	}
}

// lost 在所有在途的确认等待者退出后执行，返回证据充分的可疑条目。
func (i *isolation) lost() *entry {
	if !i.written {
		return nil
	}
	if !i.single {
		if !i.confirmed {
			i.consecutive++
			i.single = i.consecutive >= 3
		}
		return nil
	}
	e := i.last
	if e == nil || e.stage == complete {
		return nil
	}
	if !e.suspect {
		e.failures++
		e.suspect = e.failures >= 2
		return nil
	}
	if i.confirmed {
		e.trials++
		if e.trials >= 2 {
			return e
		}
	}
	return nil
}
