// Package process 封装执行子进程在 Linux 上的资源限制和核算（ADR-0042）。
package process

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"strconv"
	"time"

	"golang.org/x/sys/unix"
)

// LimitData 在加载任何租户源码之前，同时收紧数据段和额外虚拟地址空间的软硬限制。
func LimitData(limit uint64) error {
	if limit < 256<<20 || limit > 1<<30 {
		return errors.New("script: 不合法的内存限制")
	}
	if err := unix.Setrlimit(unix.RLIMIT_DATA, &unix.Rlimit{Cur: limit, Max: limit}); err != nil {
		return fmt.Errorf("script: 设置 RLIMIT_DATA: %w", err)
	}
	// Go 启动时已经为堆和运行时元数据预留了未提交的地址空间。
	// 额外限制此后的地址空间增长，防止超大连续映射先预约、再转为读写内存。
	status, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return fmt.Errorf("script: 读取初始地址空间: %w", err)
	}
	initial, err := parseMemory(status, "VmSize:")
	if err != nil {
		return err
	}
	var current unix.Rlimit
	if err := unix.Getrlimit(unix.RLIMIT_AS, &current); err != nil {
		return fmt.Errorf("script: 读取 RLIMIT_AS: %w", err)
	}
	maximum := min(initial+limit, current.Cur)
	if err := unix.Setrlimit(unix.RLIMIT_AS, &unix.Rlimit{Cur: maximum, Max: maximum}); err != nil {
		return fmt.Errorf("script: 设置 RLIMIT_AS: %w", err)
	}
	return nil
}

// PollableInput 把输入管道的描述符注册到运行时的轮询器，子进程空闲时没有线程停在 read 系统调用中。
//
// Go 1.26 起，协程进入阻塞的系统调用与 GC 停止世界存在竞态（golang/go#81759）：该协程占有的 P
// 可能不被收回，而父进程要等到本次结果才写入下一帧，整个子进程因此停住。
// 描述符归返回的文件所有，出错时也由它关闭。
func PollableInput(fd int) (*os.File, error) {
	if err := unix.SetNonblock(fd, true); err != nil {
		return nil, fmt.Errorf("script: 设置输入管道为非阻塞: %w", err)
	}
	in := os.NewFile(uintptr(fd), "input")
	// 未能注册到轮询器的文件不支持期限。继续使用会让非阻塞读直接返回 EAGAIN。
	if err := in.SetReadDeadline(time.Time{}); err != nil {
		return nil, fmt.Errorf("script: 输入管道不能注册到轮询器: %w", err)
	}
	return in, nil
}

// CPU 读取进程累计使用的用户及内核 CPU 时间，pid 为 0 时取当前进程。
func CPU(pid int) (time.Duration, error) {
	// Linux 对进程时钟的编码为 MAKE_PROCESS_CPUCLOCK(pid, CPUCLOCK_SCHED)。
	id := int32(unix.CLOCK_PROCESS_CPUTIME_ID)
	if pid > 0 {
		id = (^int32(pid) << 3) | 2 //nolint:gosec // 由 Linux 分配的 PID 最大为 2^22
	}
	var ts unix.Timespec
	if err := unix.ClockGettime(id, &ts); err != nil {
		return 0, fmt.Errorf("script: 读取进程时钟: %w", err)
	}
	return time.Duration(ts.Nano()), nil
}

// DataSize 返回受 RLIMIT_DATA 约束的地址空间大小，含运行时保留且未归还的内存。
func DataSize(pid int) (uint64, error) {
	data, err := os.ReadFile(fmt.Sprintf("/proc/%d/status", pid))
	if err != nil {
		return 0, fmt.Errorf("script: 读取子进程信息: %w", err)
	}
	return parseSize(data)
}

func parseSize(data []byte) (uint64, error) {
	return parseMemory(data, "VmData:")
}

func parseMemory(data []byte, field string) (uint64, error) {
	for line := range bytes.SplitSeq(data, []byte{'\n'}) {
		if value, ok := bytes.CutPrefix(line, []byte(field)); ok {
			fields := bytes.Fields(value)
			if len(fields) == 2 && string(fields[1]) == "kB" {
				kib, err := strconv.ParseUint(string(fields[0]), 10, 54)
				if err == nil {
					return kib << 10, nil
				}
			}
			break
		}
	}
	return 0, fmt.Errorf("script: 缺少有效的 %s", field)
}
