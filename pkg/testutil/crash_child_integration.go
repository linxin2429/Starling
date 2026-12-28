//go:build integration

package testutil

import (
	"encoding/json"
	"io"
	"os"
	"syscall"
	"testing"
)

// CrashInput 从父进程的匿名输入管道读取本轮配置。普通测试运行自动跳过子进程专用入口。
func CrashInput[T any](t *testing.T) T {
	t.Helper()
	if os.Getenv(crashChildEnv) != t.Name() {
		t.Skip("仅供断点测试父进程启动")
	}
	return CrashResume[T](t)
}

// CrashResume 在 CrashReady 后等待父进程的下一份输入。父进程只在收到预备信号后发送。
func CrashResume[T any](t *testing.T) T {
	t.Helper()
	var cfg T
	dec := json.NewDecoder(io.LimitReader(os.Stdin, crashLimit+1))
	if os.Getenv(crashChildEnv) != t.Name() || dec.Decode(&cfg) != nil {
		t.Fatal("读取断点子进程输入失败")
	}
	return cfg
}

func postCrashEvent(point string, proof any) {
	if !IsCrashChild() {
		panic("断点仅允许在独立测试子进程中使用")
	}
	data, err := json.Marshal(proof)
	if err != nil || len(data) > crashLimit {
		panic("断点证明无法编码或超过大小限制")
	}
	// ExtraFiles 的第一个描述符固定为 3。复制后独立关闭，保留原管道供下一次报告。
	fd, err := syscall.Dup(3)
	if err != nil {
		panic("断点管道不可用")
	}
	out := os.NewFile(uintptr(fd), "crash-proof")
	defer out.Close()
	if json.NewEncoder(out).Encode(crashEvent{PID: os.Getpid(), Point: point, Proof: data}) != nil {
		panic("断点证明未送达")
	}
}

// CrashReady 向父进程发送准备完成的证明并继续运行。若需等待父进程放行，随后调用 CrashResume。
func CrashReady(proof any) { postCrashEvent("", proof) }

// CrashPoint 报告已命中的实际断点并阻塞。父进程消失会导致管道关闭，不能继续执行后续业务。
func CrashPoint(point string, proof any) {
	if point == "" {
		panic("断点名不能为空")
	}
	postCrashEvent(point, proof)
	var guard [1]byte
	_, _ = os.Stdin.Read(guard[:])
	panic("父进程在终止前关闭了断点或发送了意外输入")
}
